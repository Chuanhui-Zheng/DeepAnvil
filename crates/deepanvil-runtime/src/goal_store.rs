use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::Utc;
use deepanvil_core::goal_runtime::{
    BlockerKind, BlockerSummary, GoalId, GoalOuterTurnId, GoalPauseReason, GoalRecord,
    GoalRequestedState, GoalRunId, GoalRunSnapshot, GoalState, GoalTransitionSummary,
    GoalTurnOrigin, GoalTurnStatus, GoalUpdateAck, GoalUpdateIntent, GoalUsage,
};
use deepanvil_core::goal_types::{ThreadGoal, ThreadGoalStatus, validate_thread_goal_objective};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::runtime_surface::{
    GenerationAttempt, OperationKind, OperationPhase, OperationRecord,
    SurfaceGoalGenerationIdentity, SurfaceOperationId,
};
use deepanvil_platform::fs::ExclusiveFileLock;

const SCHEMA_VERSION: i64 = 4;
const DATABASE_FILENAME: &str = "goals.sqlite3";
const LEGACY_FILENAME: &str = "goals_1.json";
const LEGACY_MIGRATION_KEY: &str = "legacy_goals_1_migrated";

#[derive(Clone, Debug)]
pub struct GoalStore {
    path: PathBuf,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GoalAuditSnapshot {
    pub outer_turns: i64,
    pub intents: i64,
    pub usage_events: i64,
    pub verifier_tokens: i64,
    pub transitions: i64,
    pub in_flight_runs: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GoalRecoveryRecord {
    pub session_id: String,
    pub goal_id: GoalId,
    pub stale_goal_run_id: GoalRunId,
    pub outer_turn_id: Option<GoalOuterTurnId>,
    pub recovered_state: GoalState,
}

#[derive(Debug)]
pub enum GoalStoreError {
    Sqlite(rusqlite::Error),
    Io(io::Error),
    Json(serde_json::Error),
    Invalid(String),
    Migration(String),
}

impl fmt::Display for GoalStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(error) => write!(formatter, "goal database error: {error}"),
            Self::Io(error) => write!(formatter, "goal database I/O error: {error}"),
            Self::Json(error) => write!(formatter, "goal database JSON error: {error}"),
            Self::Invalid(message) => formatter.write_str(message),
            Self::Migration(message) => {
                write!(formatter, "legacy goal migration failed: {message}")
            }
        }
    }
}

impl std::error::Error for GoalStoreError {}

impl From<rusqlite::Error> for GoalStoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

impl From<io::Error> for GoalStoreError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<serde_json::Error> for GoalStoreError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateGoalInput {
    pub session_id: String,
    pub objective: String,
    pub token_budget: Option<i64>,
    pub now: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BeginGoalRunInput {
    pub goal_id: GoalId,
    pub goal_run_id: GoalRunId,
    pub origin: GoalTurnOrigin,
    pub started_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BeginOuterTurnInput {
    pub goal_id: GoalId,
    pub goal_run_id: GoalRunId,
    pub outer_turn_id: GoalOuterTurnId,
    pub origin: GoalTurnOrigin,
    pub provider_turn_id: String,
    pub started_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GoalUsageEvent {
    pub usage_event_id: String,
    pub goal_id: GoalId,
    pub source: String,
    pub usage: GoalUsage,
    pub created_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GoalIntentRecord {
    pub outer_turn_id: GoalOuterTurnId,
    pub intent: GoalUpdateIntent,
    pub ack: GoalUpdateAck,
    pub created_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FinishOuterTurnInput {
    pub goal_id: GoalId,
    pub goal_run_id: GoalRunId,
    pub outer_turn_id: GoalOuterTurnId,
    pub status: deepanvil_core::goal_runtime::GoalTurnStatus,
    pub tool_count: u32,
    pub model_response_count: u32,
    pub gap_fingerprint: Option<String>,
    pub usage_event: Option<GoalUsageEvent>,
    pub finished_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FinishOuterTurnOutcome {
    pub already_finished: bool,
    pub usage: GoalUsage,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GoalSurfaceMutationContext {
    pub store_commit_id: String,
    pub command_digest: [u8; 32],
    pub goal_owner_epoch: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrepareGoalRunForSurfaceInput {
    pub session_id: String,
    pub expected_goal_id: GoalId,
    pub expected_goal_revision: u32,
    pub expected_receipt_digest: [u8; 32],
    pub goal_run_id: GoalRunId,
    pub operation: Box<OperationRecord>,
    pub origin: GoalTurnOrigin,
    pub started_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateGoalAndPrepareRunForSurfaceInput {
    pub goal: CreateGoalInput,
    pub goal_id: GoalId,
    pub goal_run_id: GoalRunId,
    pub operation: Box<OperationRecord>,
    pub origin: GoalTurnOrigin,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EditGoalAndPrepareRunForSurfaceInput {
    pub session_id: String,
    pub expected_goal_id: GoalId,
    pub expected_goal_revision: u32,
    pub expected_receipt_digest: [u8; 32],
    pub objective: String,
    pub token_budget: Option<i64>,
    pub goal_run_id: GoalRunId,
    pub operation: Box<OperationRecord>,
    pub origin: GoalTurnOrigin,
    pub started_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BeginGoalOuterTurnForSurfaceInput {
    pub session_id: String,
    pub expected_goal_id: GoalId,
    pub expected_goal_revision: u32,
    pub identity: Box<SurfaceGoalGenerationIdentity>,
    pub provider_turn_id: String,
    pub started_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FinishGoalOuterTurnForSurfaceInput {
    pub session_id: String,
    pub expected_goal_id: GoalId,
    pub expected_goal_revision: u32,
    pub identity: Box<SurfaceGoalGenerationIdentity>,
    pub status: crate::runtime_surface::GoalOuterTurnStatus,
    pub usage: crate::runtime_surface::GoalUsage,
    pub progress: GoalSurfaceTurnProgress,
    pub next_action: crate::runtime_surface::GoalOuterTurnNextAction,
    pub verification: Option<crate::runtime_surface::SurfaceGoalVerification>,
    pub continuation: Option<AdmittedGoalContinuationForSurface>,
    pub stop_reason: crate::runtime_surface::GoalContinuationStopReason,
    pub terminal: crate::runtime_surface::OperationTerminal,
    pub pause_message: String,
    pub finished_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GoalSurfaceTurnProgress {
    pub tool_count: u32,
    pub model_response_count: u32,
    pub gap_fingerprint: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdmittedGoalContinuationForSurface {
    pub reason: crate::runtime_surface::GoalContinuationAdmitReason,
    pub successor: Box<SurfaceGoalGenerationIdentity>,
    pub provider_turn_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PauseGoalForSurfaceInput {
    pub session_id: String,
    pub expected_goal_id: GoalId,
    pub expected_goal_revision: u32,
    pub expected_operation_id: SurfaceOperationId,
    pub message: String,
    pub paused_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PauseQuiescentGoalForSurfaceInput {
    pub session_id: String,
    pub expected_goal_id: GoalId,
    pub expected_goal_revision: u32,
    pub message: String,
    pub paused_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoverGoalRunForSurfaceInput {
    pub session_id: String,
    pub expected_goal_id: GoalId,
    pub expected_goal_revision: u32,
    pub stale_identity: Option<Box<SurfaceGoalGenerationIdentity>>,
    pub recovery_message: String,
    pub recovered_at: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplaceGoalContinuationForSurfaceInput {
    pub interrupted: GoalSurfaceMutationRecord,
    pub surface_previous_revision: u32,
    pub stale_run_settled: bool,
    pub recovery_message: String,
    pub recovered_at: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GoalSurfaceTokenBudgetUpdate {
    Keep,
    Set(Option<i64>),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum GoalSurfaceMutation {
    Created,
    CreatedWithRun {
        goal_run_id: GoalRunId,
        operation: Box<OperationRecord>,
        origin: GoalTurnOrigin,
    },
    Edited {
        previous_revision: u32,
    },
    Removed {
        previous_revision: u32,
        tombstone_revision: u32,
    },
    RunStarted {
        previous_revision: u32,
        goal_run_id: GoalRunId,
        operation: Box<OperationRecord>,
        origin: GoalTurnOrigin,
    },
    OuterTurnStarted {
        previous_revision: u32,
        identity: Box<SurfaceGoalGenerationIdentity>,
    },
    IntentRequested {
        previous_revision: u32,
        identity: Box<SurfaceGoalGenerationIdentity>,
        intent: GoalUpdateIntent,
    },
    IntentAcknowledged {
        previous_revision: u32,
        identity: Box<SurfaceGoalGenerationIdentity>,
        intent: GoalUpdateIntent,
        ack: GoalUpdateAck,
    },
    OuterTurnFinished {
        previous_revision: u32,
        identity: Box<SurfaceGoalGenerationIdentity>,
        status: crate::runtime_surface::GoalOuterTurnStatus,
        usage: crate::runtime_surface::GoalUsage,
        next_action: crate::runtime_surface::GoalOuterTurnNextAction,
    },
    VerificationCompleted {
        previous_revision: u32,
        identity: Box<SurfaceGoalGenerationIdentity>,
        result: crate::runtime_surface::SurfaceGoalVerification,
    },
    Paused {
        previous_revision: u32,
        goal_run_id: GoalRunId,
        operation_id: SurfaceOperationId,
        outer_turn_id: Option<GoalOuterTurnId>,
        message: String,
    },
    PausedQuiescent {
        previous_revision: u32,
        message: String,
    },
    ContinuationStopped {
        previous_revision: u32,
        predecessor: Box<SurfaceGoalGenerationIdentity>,
        decision: Box<crate::runtime_surface::GoalContinuationDecision>,
    },
    ContinuationAdmitted {
        previous_revision: u32,
        predecessor: Box<SurfaceGoalGenerationIdentity>,
        decision: Box<crate::runtime_surface::GoalContinuationDecision>,
    },
    Recovered {
        previous_revision: u32,
        stale_goal_run_id: GoalRunId,
        operation: Box<OperationRecord>,
        origin: GoalTurnOrigin,
        stale_identity: Option<Box<SurfaceGoalGenerationIdentity>>,
        stale_run_settled: bool,
        recovery_message: String,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum GoalSurfaceRowState {
    Present(GoalRecord),
    Removed,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GoalSurfaceStoreReceipt {
    pub store_commit_id: String,
    pub goal_id: GoalId,
    pub goal_revision: u32,
    pub objective_revision: u32,
    pub catalog_revision: u32,
    pub goal_owner_epoch: u64,
    pub row_state: GoalSurfaceRowState,
    pub receipt_digest: [u8; 32],
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GoalSurfaceMutationRecord {
    pub session_id: String,
    pub mutation: GoalSurfaceMutation,
    pub receipt: GoalSurfaceStoreReceipt,
}

#[derive(Debug, Default, Deserialize, Serialize)]
struct LegacyGoalDb {
    goals: BTreeMap<String, ThreadGoal>,
}

struct StoredGoal {
    record: GoalRecord,
    created_at: i64,
    updated_at: i64,
}

struct StoredGoalSurfaceState {
    goal_id: GoalId,
    goal_revision: u32,
    objective_revision: u32,
    catalog_revision: u32,
    goal_owner_epoch: u64,
    row_present: bool,
    last_receipt_digest: [u8; 32],
}

struct StoredSurfaceMutation {
    session_id: String,
    store_commit_id: String,
    command_digest: Vec<u8>,
    receipt_digest: Vec<u8>,
    payload_json: String,
}

impl GoalStore {
    pub fn load_default() -> Result<Self, GoalStoreError> {
        let home = goal_store_home(deepanvil_core::home::deepanvil_home())?;
        Self::open_with_legacy(home.join(DATABASE_FILENAME), home.join(LEGACY_FILENAME))
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self, GoalStoreError> {
        Self::open_internal(path.as_ref().to_path_buf(), None)
    }

    pub fn open_with_legacy(
        path: impl AsRef<Path>,
        legacy_path: impl AsRef<Path>,
    ) -> Result<Self, GoalStoreError> {
        Self::open_internal(
            path.as_ref().to_path_buf(),
            Some(legacy_path.as_ref().to_path_buf()),
        )
    }

    fn open_internal(path: PathBuf, legacy_path: Option<PathBuf>) -> Result<Self, GoalStoreError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let store = Self { path };
        store.initialize_schema_fenced()?;
        if let Some(legacy_path) = legacy_path.as_deref() {
            store.migrate_legacy_once(legacy_path)?;
        }
        Ok(store)
    }

    /// Initializes the schema under a sibling cross-process lock so concurrent
    /// openers of the same database serialize the DDL critical section instead
    /// of racing each other with `Immediate` transactions. DDL is idempotent
    /// (`IF NOT EXISTS`), so every opener passes through the same fenced path
    /// and the lock is held only for the short initialization.
    fn initialize_schema_fenced(&self) -> Result<(), GoalStoreError> {
        let lock_path = self.path.with_extension("sqlite3.lock");
        let _guard = ExclusiveFileLock::acquire(&lock_path)
            .map_err(|error| GoalStoreError::Io(io::Error::other(error)))?;
        self.initialize_schema()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn schema_version(&self) -> Result<i64, GoalStoreError> {
        let connection = self.connection()?;
        let version: String = connection.query_row(
            "SELECT value FROM goal_meta WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )?;
        version.parse().map_err(|error| {
            GoalStoreError::Invalid(format!("invalid goal schema version '{version}': {error}"))
        })
    }

    pub fn current_surface_receipt_digest(
        &self,
        session_id: &str,
    ) -> Result<Option<[u8; 32]>, GoalStoreError> {
        let connection = self.connection()?;
        connection
            .query_row(
                "SELECT last_receipt_digest
                 FROM goal_surface_state
                 WHERE session_id = ?1 AND row_present = 1",
                [session_id],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?
            .map(|digest| exact_digest(&digest, "receipt digest"))
            .transpose()
    }

    pub(crate) fn validate_surface_outer_turn_binding(
        &self,
        session_id: &str,
        identity: &SurfaceGoalGenerationIdentity,
    ) -> Result<GoalRecord, GoalStoreError> {
        let session_id = session_id.trim();
        if session_id.is_empty() {
            return Err(GoalStoreError::Invalid(
                "Goal outer-turn binding requires a session".to_string(),
            ));
        }
        let connection = self.connection()?;
        let stored = load_stored_goal(&connection, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal disappeared before outer-turn binding".to_string())
        })?;
        let run = stored.record.current_run.as_ref().ok_or_else(|| {
            GoalStoreError::Invalid("Goal outer-turn binding requires an open run".to_string())
        })?;
        if stored.record.goal_id.as_str() != identity.goal_id.as_str()
            || stored.record.objective_revision != identity.objective_revision.get()
            || run.goal_run_id.as_str() != identity.goal_run_id.as_str()
            || !run.in_flight
            || run.continuation_count != identity.outer_turn_count
            || run.outer_turn_id.as_ref().is_none_or(|outer_turn_id| {
                outer_turn_id.as_str() != identity.goal_outer_turn_id.as_str()
            })
        {
            return Err(GoalStoreError::Invalid(
                "Goal outer-turn binding identity is stale".to_string(),
            ));
        }
        let operation_json: String = connection.query_row(
            "SELECT surface_operation_json
             FROM goal_runs
             WHERE goal_run_id = ?1 AND goal_id = ?2 AND finished_at IS NULL",
            params![run.goal_run_id.as_str(), stored.record.goal_id.as_str()],
            |row| row.get(0),
        )?;
        let operation: OperationRecord = serde_json::from_str(&operation_json)?;
        validate_surface_goal_operation(
            &operation,
            &stored.record.goal_id,
            &run.goal_run_id,
            stored.record.objective_revision,
        )?;
        if operation.operation_id != identity.operation_fence.operation_id {
            return Err(GoalStoreError::Invalid(
                "Goal outer-turn binding operation identity is stale".to_string(),
            ));
        }
        Ok(stored.record)
    }

    pub(crate) fn claim_surface_owner_epoch(&self) -> Result<u64, GoalStoreError> {
        const OWNER_EPOCH_KEY: &str = "surface_owner_epoch";
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = transaction
            .query_row(
                "SELECT value FROM goal_meta WHERE key = ?1",
                [OWNER_EPOCH_KEY],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|value| {
                value.parse::<u64>().map_err(|_| {
                    GoalStoreError::Invalid(
                        "stored Goal surface owner epoch is not a u64".to_string(),
                    )
                })
            })
            .transpose()?
            .unwrap_or_default();
        let next = current.checked_add(1).ok_or_else(|| {
            GoalStoreError::Invalid("Goal surface owner epoch exhausted".to_string())
        })?;
        if next > i64::MAX as u64 {
            return Err(GoalStoreError::Invalid(
                "Goal surface owner epoch exceeds SQLite range".to_string(),
            ));
        }
        transaction.execute(
            "INSERT INTO goal_meta (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![OWNER_EPOCH_KEY, next.to_string()],
        )?;
        transaction.commit()?;
        Ok(next)
    }

    pub fn create_goal(&self, input: CreateGoalInput) -> Result<GoalRecord, GoalStoreError> {
        validate_thread_goal_objective(&input.objective).map_err(GoalStoreError::Invalid)?;
        if input.session_id.trim().is_empty() {
            return Err(GoalStoreError::Invalid(
                "goal session id must not be empty".to_string(),
            ));
        }
        if input.token_budget.is_some_and(|budget| budget <= 0) {
            return Err(GoalStoreError::Invalid(
                "goal token budget must be positive".to_string(),
            ));
        }

        let goal_id = GoalId::new();
        let state = GoalState::Active;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure_session_not_surface_owned(&transaction, input.session_id.trim(), "create")?;
        transaction.execute(
            "INSERT INTO goals (
                goal_id, session_id, objective, objective_revision, state,
                token_budget, created_at, updated_at
             ) VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?6)",
            params![
                goal_id.as_str(),
                input.session_id.trim(),
                input.objective.trim(),
                state_json(&state)?,
                input.token_budget,
                input.now,
            ],
        )?;
        insert_transition(
            &transaction,
            &goal_id,
            None,
            &state,
            &state,
            "created",
            input.now,
        )?;
        transaction.commit()?;
        Ok(self
            .get_by_session(input.session_id.trim())?
            .expect("created goal must be readable"))
    }

    pub(crate) fn create_goal_for_surface(
        &self,
        input: CreateGoalInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalStoreError> {
        validate_thread_goal_objective(&input.objective).map_err(GoalStoreError::Invalid)?;
        if input.session_id.trim().is_empty() {
            return Err(GoalStoreError::Invalid(
                "goal session id must not be empty".to_string(),
            ));
        }
        if input.token_budget.is_some_and(|budget| budget <= 0) {
            return Err(GoalStoreError::Invalid(
                "goal token budget must be positive".to_string(),
            ));
        }
        validate_surface_mutation_context(&context)?;

        let session_id = input.session_id.trim().to_string();
        let objective = input.objective.trim().to_string();
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        validate_surface_owner_epoch(&transaction, context.goal_owner_epoch)?;
        if let Some(replay) = replay_surface_mutation(&transaction, &context)? {
            transaction.commit()?;
            return Ok(replay);
        }
        if transaction
            .query_row(
                "SELECT 1 FROM goals WHERE session_id = ?1",
                [&session_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some()
        {
            return Err(GoalStoreError::Invalid(
                "goal already exists for the surface session".to_string(),
            ));
        }
        let previous_catalog_revision = transaction
            .query_row(
                "SELECT catalog_revision FROM goal_surface_state WHERE session_id = ?1",
                [&session_id],
                |row| row.get::<_, u32>(0),
            )
            .optional()?
            .unwrap_or_default();
        let catalog_revision = previous_catalog_revision.checked_add(1).ok_or_else(|| {
            GoalStoreError::Invalid("goal catalog revision exhausted".to_string())
        })?;
        let goal_id = GoalId::new();
        let state = GoalState::Active;
        transaction.execute(
            "INSERT INTO goals (
                goal_id, session_id, objective, objective_revision, state,
                token_budget, created_at, updated_at
             ) VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?6)",
            params![
                goal_id.as_str(),
                session_id,
                objective,
                state_json(&state)?,
                input.token_budget,
                input.now,
            ],
        )?;
        insert_transition(
            &transaction,
            &goal_id,
            None,
            &state,
            &state,
            "created",
            input.now,
        )?;
        let record = load_stored_goal(&transaction, &session_id)?
            .expect("surface-created goal must be readable")
            .record;
        let mutation = GoalSurfaceMutation::Created;
        let row_state = GoalSurfaceRowState::Present(record);
        let receipt = goal_surface_receipt(
            &context,
            &session_id,
            &mutation,
            goal_id.clone(),
            1,
            1,
            catalog_revision,
            row_state,
        )?;
        let output = GoalSurfaceMutationRecord {
            session_id: session_id.clone(),
            mutation,
            receipt,
        };
        persist_surface_mutation(&transaction, &context, &output, input.now)?;
        persist_surface_state(&transaction, &output)?;
        transaction.commit()?;
        Ok(output)
    }

    pub(crate) fn create_goal_and_prepare_run_for_surface(
        &self,
        input: CreateGoalAndPrepareRunForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalStoreError> {
        validate_thread_goal_objective(&input.goal.objective).map_err(GoalStoreError::Invalid)?;
        if input.goal.session_id.trim().is_empty() {
            return Err(GoalStoreError::Invalid(
                "goal session id must not be empty".to_string(),
            ));
        }
        if input.goal.token_budget.is_some_and(|budget| budget <= 0) {
            return Err(GoalStoreError::Invalid(
                "goal token budget must be positive".to_string(),
            ));
        }
        if input.origin == GoalTurnOrigin::Continuation {
            return Err(GoalStoreError::Invalid(
                "a continuation cannot prepare a new Goal run".to_string(),
            ));
        }
        validate_surface_mutation_context(&context)?;
        validate_surface_goal_operation(&input.operation, &input.goal_id, &input.goal_run_id, 1)?;
        let session_id = input.goal.session_id.trim().to_string();
        let objective = input.goal.objective.trim().to_string();
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        validate_surface_owner_epoch(&transaction, context.goal_owner_epoch)?;
        if let Some(replay) = replay_surface_mutation(&transaction, &context)? {
            transaction.commit()?;
            return Ok(replay);
        }
        if transaction
            .query_row(
                "SELECT 1 FROM goals WHERE session_id = ?1",
                [&session_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some()
        {
            return Err(GoalStoreError::Invalid(
                "goal already exists for the surface session".to_string(),
            ));
        }
        let previous_catalog_revision = transaction
            .query_row(
                "SELECT catalog_revision FROM goal_surface_state WHERE session_id = ?1",
                [&session_id],
                |row| row.get::<_, u32>(0),
            )
            .optional()?
            .unwrap_or_default();
        let catalog_revision = previous_catalog_revision.checked_add(1).ok_or_else(|| {
            GoalStoreError::Invalid("goal catalog revision exhausted".to_string())
        })?;
        let goal_id = input.goal_id;
        let state = GoalState::Active;
        transaction.execute(
            "INSERT INTO goals (
                goal_id, session_id, objective, objective_revision, state,
                token_budget, created_at, updated_at
             ) VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?6)",
            params![
                goal_id.as_str(),
                session_id,
                objective,
                state_json(&state)?,
                input.goal.token_budget,
                input.goal.now,
            ],
        )?;
        insert_transition(
            &transaction,
            &goal_id,
            None,
            &state,
            &state,
            "created",
            input.goal.now,
        )?;
        transaction.execute(
            "INSERT INTO goal_runs (
                goal_run_id, goal_id, status, origin, current_outer_turn_id,
                continuation_count, in_flight, started_at, finished_at,
                surface_operation_id, surface_operation_json
             ) VALUES (?1, ?2, 'preparing', ?3, NULL, 0, 0, ?4, NULL, ?5, ?6)",
            params![
                input.goal_run_id.as_str(),
                goal_id.as_str(),
                origin_name(input.origin),
                input.goal.now,
                uuid::Uuid::from_bytes(*input.operation.operation_id.as_bytes())
                    .hyphenated()
                    .to_string(),
                serde_json::to_string(&input.operation)?,
            ],
        )?;
        let record = load_stored_goal(&transaction, &session_id)?
            .expect("surface-created Goal with preparing run must be readable")
            .record;
        let mutation = GoalSurfaceMutation::CreatedWithRun {
            goal_run_id: input.goal_run_id,
            operation: input.operation,
            origin: input.origin,
        };
        let receipt = goal_surface_receipt(
            &context,
            &session_id,
            &mutation,
            goal_id,
            1,
            1,
            catalog_revision,
            GoalSurfaceRowState::Present(record),
        )?;
        let output = GoalSurfaceMutationRecord {
            session_id: session_id.clone(),
            mutation,
            receipt,
        };
        persist_surface_mutation(&transaction, &context, &output, input.goal.now)?;
        persist_surface_state(&transaction, &output)?;
        transaction.commit()?;
        Ok(output)
    }

    pub(crate) fn adopt_goal_for_surface(
        &self,
        session_id: &str,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalStoreError> {
        validate_surface_mutation_context(&context)?;
        let session_id = session_id.trim();
        if session_id.is_empty() {
            return Err(GoalStoreError::Invalid(
                "goal session id must not be empty".to_string(),
            ));
        }
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        validate_surface_owner_epoch(&transaction, context.goal_owner_epoch)?;
        if let Some(replay) = replay_surface_mutation(&transaction, &context)? {
            transaction.commit()?;
            return Ok(replay);
        }
        let previous_state = load_goal_surface_state(&transaction, session_id)?;
        if previous_state
            .as_ref()
            .is_some_and(|state| state.row_present)
        {
            return Err(GoalStoreError::Invalid(
                "goal already has a durable surface owner".to_string(),
            ));
        }
        let mut stored = load_stored_goal(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("legacy goal does not exist for adoption".to_string())
        })?;
        ensure_goal_not_in_flight(&transaction, stored.record.goal_id.as_str(), "adopt")?;
        if stored.record.current_run.is_some() {
            let adopted_at = Utc::now().timestamp();
            let previous = stored.record.state.clone();
            let next = if matches!(previous, GoalState::Complete { .. }) {
                previous.clone()
            } else {
                GoalState::Paused {
                    reason: GoalPauseReason::Recovery,
                    message: "closed a legacy Goal run without typed operation ownership"
                        .to_string(),
                }
            };
            transaction.execute(
                "UPDATE goal_runs
                 SET status = 'recovered', in_flight = 0,
                     finished_at = COALESCE(finished_at, ?1)
                 WHERE goal_id = ?2 AND finished_at IS NULL",
                params![adopted_at, stored.record.goal_id.as_str()],
            )?;
            if previous != next {
                transaction.execute(
                    "UPDATE goals SET state = ?1, updated_at = ?2 WHERE goal_id = ?3",
                    params![
                        state_json(&next)?,
                        adopted_at,
                        stored.record.goal_id.as_str()
                    ],
                )?;
                insert_transition(
                    &transaction,
                    &stored.record.goal_id,
                    None,
                    &previous,
                    &next,
                    "surface_adoption_recovery",
                    adopted_at,
                )?;
            }
            stored = load_stored_goal(&transaction, session_id)?
                .expect("adopted legacy Goal remains readable");
        }
        let catalog_revision = previous_state.map_or(Ok(1), |state| {
            state.catalog_revision.checked_add(1).ok_or_else(|| {
                GoalStoreError::Invalid("goal catalog revision exhausted".to_string())
            })
        })?;
        let mutation = GoalSurfaceMutation::Created;
        let receipt = goal_surface_receipt(
            &context,
            session_id,
            &mutation,
            stored.record.goal_id.clone(),
            1,
            stored.record.objective_revision,
            catalog_revision,
            GoalSurfaceRowState::Present(stored.record),
        )?;
        let output = GoalSurfaceMutationRecord {
            session_id: session_id.to_string(),
            mutation,
            receipt,
        };
        persist_surface_mutation(&transaction, &context, &output, stored.updated_at)?;
        persist_surface_state(&transaction, &output)?;
        transaction.commit()?;
        Ok(output)
    }

    pub(crate) fn clear_goal_for_surface(
        &self,
        session_id: &str,
        expected_goal_id: &GoalId,
        expected_goal_revision: u32,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalStoreError> {
        validate_surface_mutation_context(&context)?;
        let session_id = session_id.trim();
        if session_id.is_empty() {
            return Err(GoalStoreError::Invalid(
                "goal session id must not be empty".to_string(),
            ));
        }
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        validate_surface_owner_epoch(&transaction, context.goal_owner_epoch)?;
        if let Some(replay) = replay_surface_mutation(&transaction, &context)? {
            transaction.commit()?;
            return Ok(replay);
        }
        let state = load_goal_surface_state(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal surface state does not exist".to_string())
        })?;
        if !state.row_present
            || &state.goal_id != expected_goal_id
            || state.goal_revision != expected_goal_revision
        {
            return Err(GoalStoreError::Invalid(
                "goal surface fence is stale".to_string(),
            ));
        }
        ensure_goal_not_in_flight(&transaction, expected_goal_id.as_str(), "clear")?;
        let changed =
            transaction.execute("DELETE FROM goals WHERE session_id = ?1", [session_id])?;
        if changed != 1 {
            return Err(GoalStoreError::Invalid(
                "goal disappeared before surface clear".to_string(),
            ));
        }
        let tombstone_revision = state
            .goal_revision
            .checked_add(1)
            .ok_or_else(|| GoalStoreError::Invalid("goal revision exhausted".to_string()))?;
        let catalog_revision = state.catalog_revision.checked_add(1).ok_or_else(|| {
            GoalStoreError::Invalid("goal catalog revision exhausted".to_string())
        })?;
        let mutation = GoalSurfaceMutation::Removed {
            previous_revision: state.goal_revision,
            tombstone_revision,
        };
        let retained_context = GoalSurfaceMutationContext {
            goal_owner_epoch: state.goal_owner_epoch,
            ..context.clone()
        };
        let receipt = goal_surface_receipt(
            &retained_context,
            session_id,
            &mutation,
            state.goal_id,
            tombstone_revision,
            state.objective_revision,
            catalog_revision,
            GoalSurfaceRowState::Removed,
        )?;
        let output = GoalSurfaceMutationRecord {
            session_id: session_id.to_string(),
            mutation,
            receipt,
        };
        persist_surface_mutation(&transaction, &context, &output, Utc::now().timestamp())?;
        persist_surface_state(&transaction, &output)?;
        transaction.commit()?;
        Ok(output)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn edit_goal_for_surface(
        &self,
        session_id: &str,
        expected_goal_id: &GoalId,
        expected_goal_revision: u32,
        objective: &str,
        token_budget_update: GoalSurfaceTokenBudgetUpdate,
        updated_at: i64,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalStoreError> {
        validate_thread_goal_objective(objective).map_err(GoalStoreError::Invalid)?;
        if matches!(
            token_budget_update,
            GoalSurfaceTokenBudgetUpdate::Set(Some(budget)) if budget <= 0
        ) {
            return Err(GoalStoreError::Invalid(
                "goal token budget must be positive".to_string(),
            ));
        }
        validate_surface_mutation_context(&context)?;
        let session_id = session_id.trim();
        if session_id.is_empty() {
            return Err(GoalStoreError::Invalid(
                "goal session id must not be empty".to_string(),
            ));
        }
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        validate_surface_owner_epoch(&transaction, context.goal_owner_epoch)?;
        if let Some(replay) = replay_surface_mutation(&transaction, &context)? {
            transaction.commit()?;
            return Ok(replay);
        }
        let state = load_goal_surface_state(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal surface state does not exist".to_string())
        })?;
        if !state.row_present
            || &state.goal_id != expected_goal_id
            || state.goal_revision != expected_goal_revision
        {
            return Err(GoalStoreError::Invalid(
                "goal surface fence is stale".to_string(),
            ));
        }
        let stored = load_stored_goal(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal disappeared before surface edit".to_string())
        })?;
        ensure_goal_not_in_flight(&transaction, expected_goal_id.as_str(), "edit")?;
        let token_budget = match token_budget_update {
            GoalSurfaceTokenBudgetUpdate::Keep => stored.record.token_budget,
            GoalSurfaceTokenBudgetUpdate::Set(token_budget) => token_budget,
        };
        let objective = objective.trim();
        let objective_revision_increment =
            i64::from(u8::from(stored.record.objective != objective));
        let previous_state = stored.record.state;
        let next_state = GoalState::Active;
        transaction.execute(
            "UPDATE goals SET objective = ?1,
                objective_revision = objective_revision + ?2,
                state = ?3, token_budget = ?4, updated_at = ?5 WHERE session_id = ?6",
            params![
                objective,
                objective_revision_increment,
                state_json(&next_state)?,
                token_budget,
                updated_at,
                session_id
            ],
        )?;
        transaction.execute(
            "UPDATE goal_runs
             SET status = 'edited', in_flight = 0, finished_at = COALESCE(finished_at, ?1)
             WHERE goal_id = ?2 AND finished_at IS NULL",
            params![updated_at, expected_goal_id.as_str()],
        )?;
        insert_transition(
            &transaction,
            expected_goal_id,
            None,
            &previous_state,
            &next_state,
            "edited",
            updated_at,
        )?;
        let record = load_stored_goal(&transaction, session_id)?
            .expect("surface-edited goal must be readable")
            .record;
        let goal_revision = state
            .goal_revision
            .checked_add(1)
            .ok_or_else(|| GoalStoreError::Invalid("goal revision exhausted".to_string()))?;
        let mutation = GoalSurfaceMutation::Edited {
            previous_revision: state.goal_revision,
        };
        let retained_context = GoalSurfaceMutationContext {
            goal_owner_epoch: state.goal_owner_epoch,
            ..context.clone()
        };
        let receipt = goal_surface_receipt(
            &retained_context,
            session_id,
            &mutation,
            state.goal_id,
            goal_revision,
            record.objective_revision,
            state.catalog_revision,
            GoalSurfaceRowState::Present(record),
        )?;
        let output = GoalSurfaceMutationRecord {
            session_id: session_id.to_string(),
            mutation,
            receipt,
        };
        persist_surface_mutation(&transaction, &context, &output, updated_at)?;
        persist_surface_state(&transaction, &output)?;
        transaction.commit()?;
        Ok(output)
    }

    pub(crate) fn prepare_goal_run_for_surface(
        &self,
        input: PrepareGoalRunForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalStoreError> {
        validate_surface_mutation_context(&context)?;
        let session_id = input.session_id.trim();
        if session_id.is_empty() {
            return Err(GoalStoreError::Invalid(
                "goal session id must not be empty".to_string(),
            ));
        }
        if input.origin == GoalTurnOrigin::Continuation {
            return Err(GoalStoreError::Invalid(
                "a continuation cannot prepare a new Goal run".to_string(),
            ));
        }
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        validate_surface_owner_epoch(&transaction, context.goal_owner_epoch)?;
        if let Some(replay) = replay_surface_mutation(&transaction, &context)? {
            transaction.commit()?;
            return Ok(replay);
        }
        let state = load_goal_surface_state(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal surface state does not exist".to_string())
        })?;
        if !state.row_present
            || state.goal_id != input.expected_goal_id
            || state.goal_revision != input.expected_goal_revision
            || input.expected_receipt_digest != state.last_receipt_digest
        {
            return Err(GoalStoreError::Invalid(
                "goal surface fence is stale".to_string(),
            ));
        }
        validate_surface_goal_operation(
            &input.operation,
            &input.expected_goal_id,
            &input.goal_run_id,
            state.objective_revision,
        )?;
        let stored = load_stored_goal(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal disappeared before surface run preparation".to_string())
        })?;
        if input.origin == GoalTurnOrigin::Resume {
            if matches!(stored.record.state, GoalState::Complete { .. }) {
                return Err(GoalStoreError::Invalid(
                    "cannot resume a completed Goal".to_string(),
                ));
            }
            if stored.record.state != GoalState::Active {
                transaction.execute(
                    "UPDATE goals SET state = ?1, updated_at = ?2 WHERE goal_id = ?3",
                    params![
                        state_json(&GoalState::Active)?,
                        input.started_at,
                        input.expected_goal_id.as_str()
                    ],
                )?;
                insert_transition(
                    &transaction,
                    &input.expected_goal_id,
                    None,
                    &stored.record.state,
                    &GoalState::Active,
                    "surface_resumed",
                    input.started_at,
                )?;
            }
        } else if !stored.record.state.should_continue() {
            return Err(GoalStoreError::Invalid(format!(
                "cannot prepare a Goal run while state is {:?}",
                stored.record.state
            )));
        }
        if stored.record.current_run.is_some() {
            return Err(GoalStoreError::Invalid(
                "cannot prepare a Goal run while another run is open".to_string(),
            ));
        }
        let operation_id = uuid::Uuid::from_bytes(*input.operation.operation_id.as_bytes())
            .hyphenated()
            .to_string();
        transaction.execute(
            "INSERT INTO goal_runs (
                goal_run_id, goal_id, status, origin, current_outer_turn_id,
                continuation_count, in_flight, started_at, finished_at,
                surface_operation_id, surface_operation_json
             ) VALUES (?1, ?2, 'preparing', ?3, NULL, 0, 0, ?4, NULL, ?5, ?6)",
            params![
                input.goal_run_id.as_str(),
                input.expected_goal_id.as_str(),
                origin_name(input.origin),
                input.started_at,
                operation_id,
                serde_json::to_string(&input.operation)?,
            ],
        )?;
        let record = load_stored_goal(&transaction, session_id)?
            .expect("surface-prepared Goal run must be readable")
            .record;
        let goal_revision = state
            .goal_revision
            .checked_add(1)
            .ok_or_else(|| GoalStoreError::Invalid("goal revision exhausted".to_string()))?;
        let mutation = GoalSurfaceMutation::RunStarted {
            previous_revision: state.goal_revision,
            goal_run_id: input.goal_run_id,
            operation: input.operation,
            origin: input.origin,
        };
        let retained_context = GoalSurfaceMutationContext {
            goal_owner_epoch: state.goal_owner_epoch,
            ..context.clone()
        };
        let receipt = goal_surface_receipt(
            &retained_context,
            session_id,
            &mutation,
            state.goal_id,
            goal_revision,
            state.objective_revision,
            state.catalog_revision,
            GoalSurfaceRowState::Present(record),
        )?;
        let output = GoalSurfaceMutationRecord {
            session_id: session_id.to_string(),
            mutation,
            receipt,
        };
        persist_surface_mutation(&transaction, &context, &output, input.started_at)?;
        persist_surface_state(&transaction, &output)?;
        transaction.commit()?;
        Ok(output)
    }

    pub(crate) fn edit_goal_and_prepare_run_for_surface(
        &self,
        input: EditGoalAndPrepareRunForSurfaceInput,
        contexts: [GoalSurfaceMutationContext; 2],
    ) -> Result<Vec<GoalSurfaceMutationRecord>, GoalStoreError> {
        let [edit_context, run_context] = contexts;
        validate_thread_goal_objective(&input.objective).map_err(GoalStoreError::Invalid)?;
        if input.token_budget.is_some_and(|budget| budget <= 0)
            || input.origin == GoalTurnOrigin::Continuation
            || edit_context.store_commit_id == run_context.store_commit_id
            || edit_context.goal_owner_epoch != run_context.goal_owner_epoch
        {
            return Err(GoalStoreError::Invalid(
                "Goal edit-and-run input is invalid".to_string(),
            ));
        }
        validate_surface_mutation_context(&edit_context)?;
        validate_surface_mutation_context(&run_context)?;
        let session_id = input.session_id.trim();
        if session_id.is_empty() {
            return Err(GoalStoreError::Invalid(
                "goal session id must not be empty".to_string(),
            ));
        }
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        validate_surface_owner_epoch(&transaction, edit_context.goal_owner_epoch)?;
        let replay_edit = replay_surface_mutation(&transaction, &edit_context)?;
        let replay_run = replay_surface_mutation(&transaction, &run_context)?;
        match (replay_edit, replay_run) {
            (Some(edit), Some(run)) => {
                transaction.commit()?;
                return Ok(vec![edit, run]);
            }
            (None, None) => {}
            _ => {
                return Err(GoalStoreError::Invalid(
                    "Goal edit-and-run replay is incomplete".to_string(),
                ));
            }
        }
        let state = load_goal_surface_state(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal surface state does not exist".to_string())
        })?;
        if !state.row_present
            || state.goal_id != input.expected_goal_id
            || state.goal_revision != input.expected_goal_revision
            || input.expected_receipt_digest != state.last_receipt_digest
        {
            return Err(GoalStoreError::Invalid(
                "Goal edit-and-run fence is stale".to_string(),
            ));
        }
        let stored = load_stored_goal(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal disappeared before edit-and-run".to_string())
        })?;
        if stored.record.current_run.is_some()
            || matches!(stored.record.state, GoalState::Complete { .. })
        {
            return Err(GoalStoreError::Invalid(
                "Goal edit-and-run requires an inactive Goal without an open run".to_string(),
            ));
        }
        let objective = input.objective.trim();
        let objective_revision_increment =
            i64::from(u8::from(stored.record.objective != objective));
        transaction.execute(
            "UPDATE goals SET objective = ?1,
                objective_revision = objective_revision + ?2,
                state = ?3, token_budget = ?4, updated_at = ?5 WHERE session_id = ?6",
            params![
                objective,
                objective_revision_increment,
                state_json(&GoalState::Active)?,
                input.token_budget,
                input.started_at,
                session_id
            ],
        )?;
        if stored.record.state != GoalState::Active {
            insert_transition(
                &transaction,
                &input.expected_goal_id,
                None,
                &stored.record.state,
                &GoalState::Active,
                "surface_set_and_run",
                input.started_at,
            )?;
        }
        let edited_record = load_stored_goal(&transaction, session_id)?
            .expect("edited Goal remains readable")
            .record;
        let edited_revision = state
            .goal_revision
            .checked_add(1)
            .ok_or_else(|| GoalStoreError::Invalid("goal revision exhausted".to_string()))?;
        let edited_mutation = GoalSurfaceMutation::Edited {
            previous_revision: state.goal_revision,
        };
        let retained_edit_context = GoalSurfaceMutationContext {
            goal_owner_epoch: state.goal_owner_epoch,
            ..edit_context.clone()
        };
        let edited_receipt = goal_surface_receipt(
            &retained_edit_context,
            session_id,
            &edited_mutation,
            state.goal_id.clone(),
            edited_revision,
            edited_record.objective_revision,
            state.catalog_revision,
            GoalSurfaceRowState::Present(edited_record.clone()),
        )?;
        let edited = GoalSurfaceMutationRecord {
            session_id: session_id.to_string(),
            mutation: edited_mutation,
            receipt: edited_receipt,
        };
        persist_surface_mutation(&transaction, &edit_context, &edited, input.started_at)?;
        persist_surface_state(&transaction, &edited)?;

        validate_surface_goal_operation(
            &input.operation,
            &input.expected_goal_id,
            &input.goal_run_id,
            edited_record.objective_revision,
        )?;
        let operation_id = uuid::Uuid::from_bytes(*input.operation.operation_id.as_bytes())
            .hyphenated()
            .to_string();
        transaction.execute(
            "INSERT INTO goal_runs (
                goal_run_id, goal_id, status, origin, current_outer_turn_id,
                continuation_count, in_flight, started_at, finished_at,
                surface_operation_id, surface_operation_json
             ) VALUES (?1, ?2, 'preparing', ?3, NULL, 0, 0, ?4, NULL, ?5, ?6)",
            params![
                input.goal_run_id.as_str(),
                input.expected_goal_id.as_str(),
                origin_name(input.origin),
                input.started_at,
                operation_id,
                serde_json::to_string(&input.operation)?,
            ],
        )?;
        let run_record = load_stored_goal(&transaction, session_id)?
            .expect("Goal run remains readable")
            .record;
        let run_revision = edited_revision
            .checked_add(1)
            .ok_or_else(|| GoalStoreError::Invalid("goal revision exhausted".to_string()))?;
        let run_mutation = GoalSurfaceMutation::RunStarted {
            previous_revision: edited_revision,
            goal_run_id: input.goal_run_id,
            operation: input.operation,
            origin: input.origin,
        };
        let retained_run_context = GoalSurfaceMutationContext {
            goal_owner_epoch: state.goal_owner_epoch,
            ..run_context.clone()
        };
        let run_receipt = goal_surface_receipt(
            &retained_run_context,
            session_id,
            &run_mutation,
            state.goal_id,
            run_revision,
            run_record.objective_revision,
            state.catalog_revision,
            GoalSurfaceRowState::Present(run_record),
        )?;
        let run = GoalSurfaceMutationRecord {
            session_id: session_id.to_string(),
            mutation: run_mutation,
            receipt: run_receipt,
        };
        persist_surface_mutation(&transaction, &run_context, &run, input.started_at)?;
        persist_surface_state(&transaction, &run)?;
        transaction.commit()?;
        Ok(vec![edited, run])
    }

    pub(crate) fn begin_goal_outer_turn_for_surface(
        &self,
        input: BeginGoalOuterTurnForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalStoreError> {
        validate_surface_mutation_context(&context)?;
        let session_id = input.session_id.trim();
        if session_id.is_empty() || input.provider_turn_id.trim().is_empty() {
            return Err(GoalStoreError::Invalid(
                "Goal outer-turn admission requires a session and provider turn".to_string(),
            ));
        }
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        validate_surface_owner_epoch(&transaction, context.goal_owner_epoch)?;
        if let Some(replay) = replay_surface_mutation(&transaction, &context)? {
            transaction.commit()?;
            return Ok(replay);
        }
        let state = load_goal_surface_state(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal surface state does not exist".to_string())
        })?;
        if !state.row_present
            || state.goal_id != input.expected_goal_id
            || state.goal_revision != input.expected_goal_revision
        {
            return Err(GoalStoreError::Invalid(
                "goal surface fence is stale".to_string(),
            ));
        }
        let identity = input.identity.as_ref();
        if identity.goal_id.as_str() != input.expected_goal_id.as_str()
            || identity.objective_revision.get() != state.objective_revision
            || identity.operation_fence.generation_id.get() != 0
            || identity.predecessor_fence.is_some()
            || identity.outer_turn_count != 1
            || identity.attempt != GenerationAttempt::Initial
        {
            return Err(GoalStoreError::Invalid(
                "Goal outer-turn identity does not match the initial run fence".to_string(),
            ));
        }
        let stored = load_stored_goal(&transaction, session_id)?.ok_or_else(|| {
            GoalStoreError::Invalid("goal disappeared before outer-turn admission".to_string())
        })?;
        let current_run = stored.record.current_run.as_ref().ok_or_else(|| {
            GoalStoreError::Invalid(
                "Goal outer-turn admission requires a preparing run".to_string(),
            )
        })?;
        if current_run.goal_run_id.as_str() != identity.goal_run_id.as_str()
            || current_run.in_flight
            || current_run.outer_turn_id.is_some()
            || current_run.continuation_count != 0
            || current_run.origin == GoalTurnOrigin::Continuation
        {
            return Err(GoalStoreError::Invalid(
                "Goal outer-turn admission does not match the preparing run".to_string(),
            ));
        }
        let operation_json: String = transaction.query_row(
            "SELECT surface_operation_json
             FROM goal_runs
             WHERE goal_run_id = ?1 AND goal_id = ?2 AND finished_at IS NULL",
            params![
                current_run.goal_run_id.as_str(),
                input.expected_goal_id.as_str()
            ],
            |row| row.get(0),
        )?;
        let operation: OperationRecord = serde_json::from_str(&operation_json)?;
        validate_surface_goal_operation(
            &operation,
            &input.expected_goal_id,
            &current_run.goal_run_id,
            state.objective_revision,
        )?;
        if operation.operation_id != identity.operation_fence.operation_id {
            return Err(GoalStoreError::Invalid(
                "Goal outer-turn operation fence is not the durable run binding".to_string(),
            ));
        }
        let outer_turn_id =
            GoalOuterTurnId::parse(identity.goal_outer_turn_id.as_str().to_string())
                .map_err(GoalStoreError::Invalid)?;
        let changed = transaction.execute(
            "UPDATE goal_runs
             SET status = 'active',
                 current_outer_turn_id = ?1,
                 continuation_count = 1,
                 in_flight = 1
             WHERE goal_run_id = ?2 AND goal_id = ?3
               AND in_flight = 0 AND current_outer_turn_id IS NULL
               AND continuation_count = 0 AND finished_at IS NULL",
            params![
                outer_turn_id.as_str(),
                current_run.goal_run_id.as_str(),
                input.expected_goal_id.as_str(),
            ],
        )?;
        if changed != 1 {
            return Err(GoalStoreError::Invalid(
                "Goal preparing run changed before outer-turn admission".to_string(),
            ));
        }
        transaction.execute(
            "INSERT INTO goal_turns (
                outer_turn_id, goal_run_id, origin, provider_turn_id, status,
                tool_count, model_response_count, charged_input_tokens,
                output_tokens, verifier_tokens, gap_fingerprint, started_at, finished_at
             ) VALUES (?1, ?2, ?3, ?4, 'in_flight', 0, 0, 0, 0, 0, NULL, ?5, NULL)",
            params![
                outer_turn_id.as_str(),
