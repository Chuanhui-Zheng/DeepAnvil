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
