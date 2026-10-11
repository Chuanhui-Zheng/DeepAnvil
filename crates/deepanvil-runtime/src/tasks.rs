use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs;
use std::io;
use std::io::Read;
use std::path::{Path, PathBuf};
#[cfg(any(not(windows), test))]
use std::process::Child;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(unix)]
use std::process::Command;

use deepanvil_core::budget::BudgetUsage;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::conversation::RawToolCall;
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::provider_types::{
    ProviderError, ProviderResponse, ProviderStep, ToolCallProgress, Usage,
};
pub use deepanvil_core::task_types::TaskLifetime;
use deepanvil_core::task_types::{
    BackgroundTaskSummary, PendingToolCallSummary, SubagentActivityEntry, TaskActivitySummary,
    TaskContinuationSummary, TaskStatus, TaskType, WorkflowAgentTaskSummary,
    WorkflowPhaseTaskSummary, WorkflowTaskProgress,
};
use deepanvil_core::thread_identity::TurnId;
use deepanvil_core::thread_item_projection::ModelResponseIdentity;
use deepanvil_core::tool_types::ToolRequest;
use deepanvil_core::workflow_types::WorkflowInput;
use deepanvil_platform::fs::{
    AtomicWritePolicy, ExclusiveFileLock, VerifiedDirectory, atomic_write, open_nofollow,
};
use deepanvil_platform::process::ProcessJob;
use ring::rand::SystemRandom;
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};

use crate::agent_continuation::{
    AgentAttemptId, AgentCheckpointId, AgentContinuationError, AgentContinuationId,
    AgentContinuationStore, AgentTerminal, ChildTranscriptItem, ContinuationProjection,
    ContinuationRevision, ContinuationStatus, project_checkpoint_transcript,
};
use crate::model_response::RuntimeModelResponse;
use crate::runtime_permission::{
    RuntimePermissionContext, RuntimePermissionRequest, RuntimePermissionResponse,
};
use crate::runtime_surface::{
    DisplayText, Sha256Digest, StopOrigin, SurfaceInteractionId, SurfaceOperationFence,
    SurfaceSubagentId, SurfaceTask, SurfaceTaskId, SurfaceTaskStatus, SurfaceTaskType,
    TaskRevision, UnixMillis, UsageTotals as SurfaceUsageTotals,
};
use crate::subagent_event_relay::{
    RelayError, RelayLease, RelayReadTarget, RelayRecord, SubagentEventRelay,
    SubagentEventRelayReader,
};
use crate::thread_store::redact_sensitive_text;

#[cfg(test)]
static TYPED_PROVIDER_OUTCOME_WRITE_FAILURES: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, usize>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
static TASK_INDEX_WRITE_FAILURES: std::sync::OnceLock<Mutex<HashSet<String>>> =
    std::sync::OnceLock::new();

pub(crate) const TASK_LEASE_DURATION_MS: i64 = 30_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskLease {
    pub(crate) task_id: String,
    pub(crate) owner_id: String,
    pub(crate) epoch: u64,
    pub(crate) expires_at_ms: i64,
}

impl TaskLease {
    /// Returns the task identity guarded by this lease.
    #[allow(dead_code)] // Consumed by the detached-worker wiring in Task 4.
    pub(crate) fn task_id(&self) -> &str {
        &self.task_id
    }

    /// Returns the owner identity guarded by this lease.
    #[allow(dead_code)] // Consumed by the detached-worker wiring in Task 4.
    pub(crate) fn owner_id(&self) -> &str {
        &self.owner_id
    }

    /// Returns the monotonically increasing lease epoch.
    #[allow(dead_code)] // Consumed by the detached-worker wiring in Task 4.
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct WorkerExitFence {
    worker_pid: u32,
    adoption_revision: u64,
    lease_owner: Option<String>,
    lease_epoch: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskLeaseError {
    Held {
        owner_id: String,
        expires_at_ms: i64,
    },
    Fenced,
    NotFound,
    Terminal,
    Relay(RelayError),
    Persistence(String),
}

impl fmt::Display for TaskLeaseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Held {
                owner_id,
                expires_at_ms,
            } => write!(
                formatter,
                "task lease is held by {owner_id} until {expires_at_ms}"
            ),
            Self::Fenced => formatter.write_str("task lease is no longer current"),
            Self::NotFound => formatter.write_str("task was not found"),
            Self::Terminal => formatter.write_str("task is already terminal"),
            Self::Relay(error) => write!(formatter, "subagent relay rejected event: {error}"),
            Self::Persistence(error) => write!(formatter, "task persistence failed: {error}"),
        }
    }
}

impl std::error::Error for TaskLeaseError {}

#[derive(Clone)]
pub struct TaskRegistry {
    session_id: String,
    spill_directory: Option<PathBuf>,
    owner_id: String,
    inner: Arc<Mutex<HashMap<String, TaskRecord>>>,
    cancelled_roots: Arc<Mutex<HashSet<String>>>,
    typed_provider_outcomes: Arc<Mutex<HashMap<String, DurableTypedProviderOutcome>>>,
    continuation_store: AgentContinuationStore,
    #[cfg(test)]
    pub(crate) continuation_lease_duration_ms: Option<i64>,
    /// Durable actor-issued capabilities for detached child surface writes.
    /// This is deliberately separate from the task mirror: task records can
    /// be imported by id, while a binding is scoped to this session and the
    /// exact continuation attempt that the actor admitted.
    detached_bindings: Arc<Mutex<HashMap<String, DetachedSubagentBinding>>>,
    /// Durable request/response mailbox used by detached workers when a
    /// capability prompt crosses the process boundary. The surface actor is
    /// the only component that may resolve a pending entry.
    detached_permission_requests: Arc<Mutex<HashMap<String, DetachedPermissionRequest>>>,
    /// Actor-only signing keys for detached permission responses. Private
    /// material is process-local and is never persisted or passed to workers;
    /// a process restart therefore fails closed (it can still issue Deny).
    detached_permission_signers: Arc<Mutex<HashMap<String, Arc<Ed25519KeyPair>>>>,
    /// Serialize binding registration within one registry. This keeps the
    /// durable binding write and process-local signer installation atomic from
    /// sibling callers; cross-process instances still use the session lock.
    detached_binding_registration: Arc<Mutex<()>>,
    /// Next submission sequence; see `TaskRecord::sequence`.
    next_sequence: Arc<AtomicU64>,
    child_budgets: Arc<
        Mutex<
            HashMap<(Option<String>, String), crate::child_budget_ledger::ChildBudgetReservation>,
        >,
    >,
    /// Serialises admission decisions for this tree's execution scope and
    /// wakes the callers waiting for a lease. One registry is one root task
    /// tree, so this is the scope's arbiter and not a process-wide lock.
    scope_arbiter: Arc<crate::execution_scope::ScopeArbiter>,
    persistence: Option<Arc<TaskPersistence>>,
    persistent_open_error: Option<Arc<str>>,
    recover_persisted_active_tasks: bool,
    artifact_storage: Arc<TaskArtifactStorage>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DetachedSubagentBinding {
    pub(crate) task_id: String,
    pub(crate) subagent_id: String,
    pub(crate) parent_task_id: Option<String>,
    pub(crate) task_revision: TaskRevision,
    pub(crate) attempt_id: AgentAttemptId,
    /// Durable identity of the operation that admitted this detached child.
    /// It is context, not a bearer capability; the actor still validates the
    /// current thread owner and operation history before using it.
    #[serde(default)]
    pub(crate) parent_fence: Option<SurfaceOperationFence>,
    /// Random actor-issued capability digest.  It is never derived solely
    /// from compatibility/configuration data.
    pub(crate) authority_digest: Sha256Digest,
    /// Public half of the actor-only Ed25519 response signer. The private key
    /// remains in the parent process and is never persisted or given to the
    /// detached worker.
    pub(crate) permission_response_public_key: [u8; 32],
}

fn validate_detached_subagent_binding(
    map_key: Option<&str>,
    binding: &DetachedSubagentBinding,
) -> Result<(), String> {
    if map_key.is_some_and(|key| key != binding.task_id)
        || SurfaceTaskId::try_new(binding.task_id.clone()).is_err()
        || SurfaceSubagentId::try_new(binding.subagent_id.clone()).is_err()
        || binding.attempt_id.as_str().is_empty()
        || binding.task_revision.get() == 0
        || binding
            .authority_digest
            .as_bytes()
            .iter()
            .all(|byte| *byte == 0)
        || binding
            .permission_response_public_key
            .iter()
            .all(|byte| *byte == 0)
    {
        return Err("detached subagent binding failed identity validation".to_string());
    }
    if let Some(parent_fence) = binding.parent_fence.as_ref()
        && (parent_fence
            .thread_id
            .as_bytes()
            .iter()
            .all(|byte| *byte == 0)
            || parent_fence
                .operation_id
                .as_bytes()
                .iter()
                .all(|byte| *byte == 0)
            || parent_fence.thread_owner_epoch.get() == 0)
    {
        return Err("detached subagent binding has an invalid parent fence".to_string());
    }
    Ok(())
}

fn validate_detached_subagent_binding_map(
    bindings: &HashMap<String, DetachedSubagentBinding>,
) -> Result<(), String> {
    if bindings.len() > MAX_DETACHED_BINDINGS {
        return Err(format!(
            "detached binding map contains too many records ({} > {})",
            bindings.len(),
            MAX_DETACHED_BINDINGS
        ));
    }
    let encoded_bytes = serde_json::to_vec(bindings)
        .map_err(|error| format!("detached binding map is not serializable: {error}"))?
        .len();
    if encoded_bytes > MAX_DETACHED_BINDING_FILE_BYTES {
        return Err(format!(
            "detached binding map is too large ({} > {})",
            encoded_bytes, MAX_DETACHED_BINDING_FILE_BYTES
        ));
    }
    for (map_key, binding) in bindings {
        let encoded_entry_bytes = serde_json::to_vec(binding)
            .map_err(|error| format!("detached binding is not serializable: {error}"))?
            .len();
        if encoded_entry_bytes > MAX_DETACHED_BINDING_ENTRY_BYTES {
            return Err(format!(
                "detached binding '{}' exceeds the {} byte limit",
                map_key, MAX_DETACHED_BINDING_ENTRY_BYTES
            ));
        }
        validate_detached_subagent_binding(Some(map_key), binding)?;
    }
    Ok(())
}

const DETACHED_PERMISSION_SCHEMA_VERSION: u16 = 3;
/// Bound the process-independent mailbox before parsing or rewriting it. A
/// detached child is untrusted input and must not be able to make every actor
/// tick deserialize an unbounded JSON map.
const MAX_DETACHED_PERMISSION_REQUESTS: usize = 256;
const MAX_DETACHED_PERMISSION_REQUEST_ID_BYTES: usize = 256;
const MAX_DETACHED_PERMISSION_REASON_BYTES: usize = 64 * 1024;
const MAX_DETACHED_PERMISSION_ENTRY_BYTES: usize = 256 * 1024;
const MAX_DETACHED_PERMISSION_MAILBOX_BYTES: usize = 8 * 1024 * 1024;
const MAX_DETACHED_PERMISSION_FILE_BYTES: usize = 16 * 1024 * 1024;
const MAX_DETACHED_BINDINGS: usize = 256;
const MAX_DETACHED_BINDING_ENTRY_BYTES: usize = 64 * 1024;
const MAX_DETACHED_BINDING_FILE_BYTES: usize = 4 * 1024 * 1024;

/// A process-independent permission handoff. It intentionally repeats the
/// child owner tuple instead of relying on a task id lookup: every field is
/// checked against the durable detached binding before a response is written.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DetachedPermissionRequest {
    pub(crate) schema_version: u16,
    pub(crate) key: String,
    /// Stable surface identity derived from the actor-issued binding. Persisting
    /// it makes actor restart idempotent while preventing a child mailbox
    /// writer from selecting a different interaction.
    pub(crate) interaction_id: SurfaceInteractionId,
    pub(crate) request: RuntimePermissionRequest,
    pub(crate) attempt_id: AgentAttemptId,
    pub(crate) authority_digest: Sha256Digest,
    /// Public key used to authenticate an actor-issued Allow response.
    pub(crate) permission_response_public_key: [u8; 32],
    pub(crate) request_digest: Sha256Digest,
    pub(crate) response: Option<RuntimePermissionResponse>,
    pub(crate) response_digest: Option<Sha256Digest>,
    /// Ed25519 signature over the request-bound response. Deny responses are
    /// intentionally unsigned because an unauthenticated Deny is fail-closed.
    pub(crate) response_signature: Option<Vec<u8>>,
}

impl DetachedPermissionRequest {
    pub(crate) fn is_pending(&self) -> bool {
        self.response.is_none()
    }

    pub(crate) fn verify_request_digest(&self) -> bool {
        detached_permission_request_digest(
            &self.request,
            &self.attempt_id,
            &self.authority_digest,
            &self.interaction_id,
            &self.permission_response_public_key,
        )
        .is_ok_and(|digest| digest == self.request_digest)
    }

    pub(crate) fn verify_response_digest(&self) -> bool {
        match (&self.response, &self.response_digest) {
            (None, None) => true,
            (Some(response), Some(digest)) => {
                detached_permission_response_digest(&self.request_digest, response)
                    .is_ok_and(|expected| *digest == expected)
            }
            _ => false,
        }
    }

    /// Verifies an actor response against the public key carried by this
    /// record. This is useful for intrinsic mailbox validation, but callers
    /// at a worker/actor trust boundary must use
    /// `verify_response_signature_with_key` with the immutable binding key.
    pub(crate) fn verify_response_signature(&self) -> bool {
        self.verify_response_signature_with_key(&self.permission_response_public_key)
    }

    pub(crate) fn verify_response_signature_with_key(&self, public_key: &[u8; 32]) -> bool {
        match (&self.response, &self.response_signature) {
            (None, None) => true,
            (Some(response), None)
                if response.decision == crate::protocol::PermissionResponseDecision::Deny =>
            {
                true
            }
            (Some(response), Some(signature))
                if response.decision == crate::protocol::PermissionResponseDecision::Allow
                    && signature.len() == DETACHED_PERMISSION_SIGNATURE_BYTES =>
            {
                verify_detached_permission_response_signature(
                    &self.request_digest,
                    response,
                    signature,
                    public_key,
                )
            }
            _ => false,
        }
    }
}

fn detached_permission_request_digest(
    request: &RuntimePermissionRequest,
    attempt_id: &AgentAttemptId,
    authority_digest: &Sha256Digest,
    interaction_id: &SurfaceInteractionId,
    permission_response_public_key: &[u8; 32],
) -> Result<Sha256Digest, String> {
    let bytes = canonical_json_bytes(&(
        request,
        attempt_id,
        authority_digest,
        interaction_id,
        permission_response_public_key,
    ))
    .map_err(|error| format!("detached permission request is not serializable: {error}"))?;
    Ok(Sha256Digest::digest(bytes))
}

fn detached_permission_response_digest(
    request_digest: &Sha256Digest,
    response: &RuntimePermissionResponse,
) -> Result<Sha256Digest, String> {
    let bytes = canonical_json_bytes(&(request_digest, response))
        .map_err(|error| format!("detached permission response is not serializable: {error}"))?;
    Ok(Sha256Digest::digest(bytes))
}

const DETACHED_PERMISSION_SIGNATURE_BYTES: usize = 64;

fn detached_permission_response_signing_bytes(
    request_digest: &Sha256Digest,
    response: &RuntimePermissionResponse,
) -> Result<Vec<u8>, serde_json::Error> {
    let mut bytes = b"deepanvil.detached-permission.response.v1\0".to_vec();
    bytes.extend(canonical_json_bytes(&(request_digest, response))?);
    Ok(bytes)
}

fn verify_detached_permission_response_signature(
    request_digest: &Sha256Digest,
    response: &RuntimePermissionResponse,
    signature: &[u8],
    public_key: &[u8; 32],
) -> bool {
    let Ok(message) = detached_permission_response_signing_bytes(request_digest, response) else {
        return false;
    };
    UnparsedPublicKey::new(&ED25519, public_key)
        .verify(&message, signature)
        .is_ok()
}

fn detached_signer_key(task_id: &str, attempt_id: &AgentAttemptId) -> String {
    format!("{task_id}:{}", attempt_id.as_str())
}

/// Derive the surface interaction identity from actor-issued capability
/// material.  The detached worker may write the mailbox record, but it must
/// not be able to choose which interaction the actor will attach to it.
pub(crate) fn detached_permission_interaction_id(
    binding: &DetachedSubagentBinding,
    request_id: &str,
) -> Result<SurfaceInteractionId, String> {
    let material = canonical_json_bytes(&(
        "deepanvil.detached-permission.interaction.v1",
        &binding.task_id,
        &binding.subagent_id,
        &binding.task_revision,
        &binding.attempt_id,
        &binding.authority_digest,
        request_id,
    ))
    .map_err(|error| format!("detached interaction identity is not serializable: {error}"))?;
    let digest = Sha256Digest::digest(material);
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    // SurfaceInteractionId intentionally accepts UUIDv7 only.  Preserve that
    // wire invariant while using the digest as the deterministic payload.
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    SurfaceInteractionId::try_from_bytes(bytes)
        .map_err(|error| format!("detached interaction identity is invalid: {error}"))
}

fn generate_detached_permission_signer() -> Result<([u8; 32], Arc<Ed25519KeyPair>), String> {
    let rng = SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng)
        .map_err(|_| "failed to generate detached permission response signer".to_string())?;
    let signer = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref())
        .map_err(|_| "failed to parse detached permission response signer".to_string())?;
    let public_key =
        signer.public_key().as_ref().try_into().map_err(|_| {
            "detached permission response public key has an invalid length".to_string()
        })?;
    Ok((public_key, Arc::new(signer)))
}

/// serde_json preserves a `HashMap`'s iteration order, which is not stable
/// across process boundaries because each map gets a fresh hash seed. Mailbox
/// digests therefore use a canonical JSON representation with object keys
/// sorted recursively; arrays retain their order because it is part of the
/// request semantics.
fn canonical_json_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>, serde_json::Error> {
    fn canonicalize(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Array(values) => {
                serde_json::Value::Array(values.into_iter().map(canonicalize).collect::<Vec<_>>())
            }
            serde_json::Value::Object(values) => {
                let mut entries = values.into_iter().collect::<Vec<_>>();
                entries.sort_by(|left, right| left.0.cmp(&right.0));
                let mut sorted = serde_json::Map::with_capacity(entries.len());
                for (key, value) in entries {
                    sorted.insert(key, canonicalize(value));
                }
                serde_json::Value::Object(sorted)
            }
            scalar => scalar,
        }
    }

    serde_json::to_vec(&canonicalize(serde_json::to_value(value)?))
}

/// Validate a mailbox record before it is exposed to either a worker or the
/// surface actor.  The map key is part of the authenticated identity: a
/// record copied under another key must never become addressable through that
/// alias.
fn validate_detached_permission_entry(
    map_key: Option<&str>,
    entry: &DetachedPermissionRequest,
) -> Result<(), String> {
    let encoded_entry_bytes = serde_json::to_vec(entry)
        .map_err(|error| {
            format!("detached permission mailbox record is not serializable: {error}")
        })?
        .len();
    let owner_key_matches = match &entry.request.context {
        RuntimePermissionContext::Child {
            task_id,
            agent_id,
            tool_call_id,
            origin,
            ..
        } => {
            *origin == crate::runtime_surface::SurfacePermissionOrigin::ChildAgent
                && !entry.request.id.is_empty()
                && entry.request.id == tool_call_id.as_str()
                && !agent_id.as_str().is_empty()
                && entry.key
                    == format!(
                        "{}:{}:{}",
                        task_id.as_str(),
                        entry.attempt_id.as_str(),
                        entry.request.id
                    )
        }
        RuntimePermissionContext::Foreground { .. } => false,
    };
    if entry.schema_version != DETACHED_PERMISSION_SCHEMA_VERSION
        || encoded_entry_bytes > MAX_DETACHED_PERMISSION_ENTRY_BYTES
        || map_key.is_some_and(|key| key != entry.key)
        || !owner_key_matches
        || entry
            .permission_response_public_key
            .iter()
            .all(|byte| *byte == 0)
        || entry.request.id.len() > MAX_DETACHED_PERMISSION_REQUEST_ID_BYTES
        || entry
            .request
            .reason
            .as_ref()
            .is_some_and(|reason| reason.len() > MAX_DETACHED_PERMISSION_REASON_BYTES)
        || !entry.verify_request_digest()
        || !entry.verify_response_digest()
        || !entry.verify_response_signature()
    {
        return Err("detached permission mailbox record failed integrity validation".to_string());
    }
    Ok(())
}

/// Retries compare the request payload and actor-issued owner tuple directly,
/// including the deterministic interaction identity and request digest.
fn detached_permission_identity_matches(
    existing: &DetachedPermissionRequest,
    request: &RuntimePermissionRequest,
    binding: &DetachedSubagentBinding,
) -> bool {
    if existing.request != *request
        || existing.attempt_id != binding.attempt_id
        || existing.authority_digest != binding.authority_digest
        || existing.permission_response_public_key != binding.permission_response_public_key
    {
        return false;
    }

    // The mailbox is child-writable.  Comparing only the self-reported owner
    // tuple would let a writer replace the interaction id and recompute a
    // self-consistent digest, turning a conflicting record into an apparent
    // retry.  Re-derive both values from the actor-issued binding before
    // accepting idempotency.
    let Ok(expected_interaction_id) = detached_permission_interaction_id(binding, &request.id)
    else {
        return false;
    };
    if existing.interaction_id != expected_interaction_id {
        return false;
    }
    detached_permission_request_digest(
        request,
        &binding.attempt_id,
        &binding.authority_digest,
        &expected_interaction_id,
        &binding.permission_response_public_key,
    )
    .is_ok_and(|expected_digest| existing.request_digest == expected_digest)
}

/// Binds a mailbox record to the actor-issued detached capability. The
/// mailbox is writable by the child process, so its self-reported authority
/// digest and public key are not sufficient evidence on their own.
pub(crate) fn validate_detached_permission_binding(
    entry: &DetachedPermissionRequest,
    binding: &DetachedSubagentBinding,
) -> Result<(), String> {
    let owner_matches = match &entry.request.context {
        RuntimePermissionContext::Child {
            task_id,
            task_revision,
            agent_id,
            origin,
            ..
        } => {
            *origin == crate::runtime_surface::SurfacePermissionOrigin::ChildAgent
                && task_id.as_str() == binding.task_id
                && *task_revision == binding.task_revision
                && agent_id.as_str() == binding.subagent_id
        }
        RuntimePermissionContext::Foreground { .. } => false,
    };
    let expected_key = format!(
        "{}:{}:{}",
        binding.task_id,
        binding.attempt_id.as_str(),
        entry.request.id
    );
    let request_digest_matches = detached_permission_request_digest(
        &entry.request,
        &entry.attempt_id,
        &entry.authority_digest,
        &entry.interaction_id,
        &binding.permission_response_public_key,
    )
    .is_ok_and(|digest| digest == entry.request_digest);
    let interaction_id_matches = detached_permission_interaction_id(binding, &entry.request.id)
        .is_ok_and(|expected| expected == entry.interaction_id);
    if !owner_matches
        || entry.key != expected_key
        || entry.attempt_id != binding.attempt_id
        || entry.authority_digest != binding.authority_digest
        || entry.permission_response_public_key != binding.permission_response_public_key
        || !interaction_id_matches
        || !request_digest_matches
    {
        return Err("detached permission request does not match its actor binding".to_string());
    }
    Ok(())
}

fn detached_permission_binding_from_map(
    bindings: &HashMap<String, DetachedSubagentBinding>,
    entry: &DetachedPermissionRequest,
) -> Result<DetachedSubagentBinding, String> {
    let task_id = match &entry.request.context {
        RuntimePermissionContext::Child { task_id, .. } => task_id.as_str(),
        RuntimePermissionContext::Foreground { .. } => {
            return Err("detached permission response owner is not child-scoped".to_string());
        }
    };
    let binding = bindings
        .get(task_id)
        .cloned()
        .ok_or_else(|| "detached permission owner binding is unavailable".to_string())?;
    validate_detached_subagent_binding(Some(task_id), &binding)?;
    validate_detached_permission_binding(entry, &binding)?;
    Ok(binding)
}

fn validate_detached_permission_map(
    entries: &HashMap<String, DetachedPermissionRequest>,
) -> Result<(), String> {
    if entries.len() > MAX_DETACHED_PERMISSION_REQUESTS {
        return Err(format!(
            "detached permission mailbox contains too many records ({} > {})",
            entries.len(),
            MAX_DETACHED_PERMISSION_REQUESTS
        ));
    }
    let encoded_bytes = serde_json::to_vec(entries)
        .map_err(|error| format!("detached permission mailbox is not serializable: {error}"))?
        .len();
    if encoded_bytes > MAX_DETACHED_PERMISSION_MAILBOX_BYTES {
        return Err(format!(
            "detached permission mailbox is too large ({} > {})",
            encoded_bytes, MAX_DETACHED_PERMISSION_MAILBOX_BYTES
        ));
    }
    for (map_key, entry) in entries {
        validate_detached_permission_entry(Some(map_key), entry)?;
    }
    Ok(())
}

impl fmt::Debug for TaskRegistry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskRegistry")
            .field("session_id", &self.session_id)
            .field("persistent", &self.persistence.is_some())
            .field("persistent_open_error", &self.persistent_open_error)
            .field(
                "recover_persisted_active_tasks",
                &self.recover_persisted_active_tasks,
            )
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum TaskArtifactStorage {
    Recorded {
        // Each workspace keeps its selected session directory across registry clones.
        workflow_sessions: Mutex<HashMap<PathBuf, PathBuf>>,
    },
    ProcessLocal {
        scratch: Mutex<Option<WorkflowScratch>>,
    },
}

impl TaskArtifactStorage {
    fn recorded() -> Arc<Self> {
        Arc::new(Self::Recorded {
            workflow_sessions: Mutex::new(HashMap::new()),
        })
    }
}

struct WorkflowScratch {
    session: Arc<VerifiedDirectory>,
    directory: tempfile::TempDir,
}

impl fmt::Debug for WorkflowScratch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.directory.fmt(formatter)
    }
}

impl WorkflowScratch {
    fn new() -> io::Result<Self> {
        let directory = tempfile::Builder::new()
            .prefix("deepanvil-ephemeral-runtime-")
            .tempdir_in(std::env::temp_dir().canonicalize()?)?;
        let root = VerifiedDirectory::open(directory.path())?;
        root.create_directory("workflow-session".as_ref())?;
        let session = Arc::new(root.child("workflow-session".as_ref())?);
        Ok(Self { session, directory })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskHandle {
    pub id: String,
    pub task_type: TaskType,
    pub workflow_run_id: Option<String>,
}

#[derive(Clone, Debug)]
pub enum MainSessionTerminalUpdate {
    Blocked {
        error: String,
    },
    Completed {
        result: String,
    },
    Failed {
        error: String,
    },
    ApprovalRequired {
        summary: String,
        pending_tool_call: Option<PendingToolCallSummary>,
        pending_provider_response: Option<RuntimeModelResponse>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TaskTerminalTransition {
    pub is_backgrounded: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct LegacyTerminalTaskReconciliationRecord {
    id: String,
    status: TaskStatus,
    description: String,
    created_at_ms: i64,
    started_at_ms: Option<i64>,
    completed_at_ms: Option<i64>,
    usage: Option<UsageTotals>,
    result: Option<String>,
    error: Option<String>,
    retry_count: u32,
    output_truncated: bool,
    publication_revision: u64,
}

impl LegacyTerminalTaskReconciliationRecord {
    #[cfg(test)]
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    #[cfg(test)]
    pub(crate) fn status(&self) -> TaskStatus {
        self.status
    }

    #[cfg(test)]
    pub(crate) fn publication_revision(&self) -> u64 {
        self.publication_revision
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LegacyTerminalTaskReconciliationReceipt {
    session_id: String,
    publication_horizon: u64,
    digest: Sha256Digest,
    records: Vec<LegacyTerminalTaskReconciliationRecord>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct LegacyActiveTaskAdoptionRecord {
    id: String,
    description: String,
    created_at_ms: i64,
    started_at_ms: Option<i64>,
