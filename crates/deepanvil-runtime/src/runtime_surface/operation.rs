use super::identity::{
    AcpRequestId, ByteOffset, CanonicalDomainName, CanonicalMime, CanonicalPath, CanonicalUri,
    CommitClass, DisplayText, DurableRevision, DurationMillis, GoalObjectiveRevision,
    HostIncarnation, InputCatalogRevision, MonotonicInstant, NonEmptyText, NonEmptyVec,
    PolicyEpoch, SafeDiagnosticText, SequenceNumber, Set, SettingsRevision, Sha256Digest,
    SurfaceAdmissionLeaseId, SurfaceCapability, SurfaceCatalogEntryId, SurfaceCommitId,
    SurfaceConnectionId, SurfaceCursor, SurfaceEventId, SurfaceFinalizeIntentId,
    SurfaceGenerationId, SurfaceGoalId, SurfaceGoalOuterTurnId, SurfaceGoalRunId,
    SurfaceIncarnation, SurfaceInputCorrelationId, SurfaceItemId, SurfaceOperationFence,
    SurfaceOperationId, SurfaceRequestId, SurfaceSettlementId, SurfaceTaskId, SurfaceTurnId,
    SurfaceWorkflowResultId, SurfaceWorkflowRunId, ThreadOwnerEpoch, UnixMillis,
};
use super::projection::SurfaceOperationCompletionProof;
use deepanvil_core::goal_runtime::BlockerSummary;
use serde::{Deserialize, Deserializer, Serialize};

pub const SURFACE_RESERVATION_LEASE_MS: u64 = 30_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceInputBindingKind {
    File,
    Directory,
    Skill,
    Plugin,
    Workflow,
    McpResource,
    McpResourceTemplate,
    McpTool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceInputBinding {
    pub kind: SurfaceInputBindingKind,
    pub identity: SurfaceCatalogEntryId,
    pub observed_catalog_revision: InputCatalogRevision,
    pub observed_settings_revision: SettingsRevision,
    pub label: NonEmptyText,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SurfaceLegacyPath(pub DisplayText);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SurfaceLegacyUri(pub DisplayText);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceLegacyMentionKind {
    File,
    Directory,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceLegacyMentionTarget {
    File {
        root: SurfaceLegacyPath,
        path: SurfaceLegacyPath,
        kind: SurfaceLegacyMentionKind,
    },
    Skill {
        id: DisplayText,
        path: SurfaceLegacyPath,
    },
    Plugin {
        name: DisplayText,
        manifest_path: SurfaceLegacyPath,
    },
    Resource {
        server: DisplayText,
        uri: SurfaceLegacyUri,
    },
    ResourceTemplate {
        server: DisplayText,
        uri_template: SurfaceLegacyUri,
    },
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SurfaceImageDetail {
    Low,
    #[default]
    High,
    Original,
    Auto,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum SurfaceImageSource {
    Base64 {
        media_type: CanonicalMime,
        data: String,
        digest: Sha256Digest,
    },
    Url {
        url: CanonicalUri,
    },
    File {
        file_id: NonEmptyText,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceInputBindingRequest {
    ExactCatalog {
        kind: SurfaceInputBindingKind,
        identity: SurfaceCatalogEntryId,
        observed_catalog_revision: InputCatalogRevision,
        observed_settings_revision: SettingsRevision,
        label: NonEmptyText,
    },
    LegacyJsonlMention {
        name: DisplayText,
        visible: DisplayText,
        start: ByteOffset,
        end: ByteOffset,
        target: SurfaceLegacyMentionTarget,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceInputRequestBlock {
    Text {
        text: DisplayText,
    },
    Binding {
        binding: SurfaceInputBindingRequest,
    },
    ResourceLink {
        uri: CanonicalUri,
        name: NonEmptyText,
        description: Option<DisplayText>,
        mime: Option<CanonicalMime>,
    },
    EmbeddedText {
        uri: CanonicalUri,
        mime: CanonicalMime,
        text: DisplayText,
        digest: Sha256Digest,
    },
    Image {
        source: SurfaceImageSource,
        #[serde(default)]
        detail: SurfaceImageDetail,
    },
}

impl SurfaceInputRequest {
    /// The request for `text`, the prompt a client built, followed by
    /// `more` blocks, such as its images: `text` goes as one `Text` block,
    /// as v0.6.5 sends a prompt, and `typed`, what of it the person typed,
    /// goes beside the blocks. Without a record all of it was typed.
    pub fn prompt(
        text: &str,
        typed: Option<&deepanvil_core::conversation::TypedParts>,
        more: impl IntoIterator<Item = SurfaceInputRequestBlock>,
    ) -> Self {
        let blocks = std::iter::once(SurfaceInputRequestBlock::Text {
            text: DisplayText::new(text),
        })
        .chain(more)
        .collect();
        Self {
            blocks: NonEmptyVec::try_new(blocks).expect("a prompt has its text block"),
            typed: typed.cloned(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceInputBlock {
    Text {
        text: DisplayText,
    },
    Binding {
        binding: SurfaceInputBinding,
    },
    ResourceLink {
        uri: CanonicalUri,
        name: NonEmptyText,
        description: Option<DisplayText>,
        mime: Option<CanonicalMime>,
    },
    EmbeddedText {
        uri: CanonicalUri,
        mime: CanonicalMime,
        text: DisplayText,
        digest: Sha256Digest,
    },
    Image {
        source: SurfaceImageSource,
        detail: SurfaceImageDetail,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceInput {
    pub blocks: NonEmptyVec<SurfaceInputBlock>,
    pub canonical_text: DisplayText,
    /// What of `canonical_text` the person typed, when not all of it: the
    /// request's record, and never an embedded file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub typed: Option<deepanvil_core::conversation::TypedParts>,
    pub bindings_digest: Sha256Digest,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceInputRequest {
    pub blocks: NonEmptyVec<SurfaceInputRequestBlock>,
    /// What of the request's text the person typed, as byte ranges of the
    /// text the runtime joins from the blocks; the rest a client attached,
    /// such as what an `@` mention read, an MCP prompt's text or a recurring
    /// run's frame, and it invokes no skill. Without it, the `Text` blocks
    /// and image labels were typed. v0.6.5 and earlier do not read it, and
    /// the digest of a saved batch leaves it out, so they open a conversation
    /// that has it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub typed: Option<deepanvil_core::conversation::TypedParts>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LegacyTurnId(pub DisplayText);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OperationOrigin {
    TuiUser,
    Headless,
    TuiWorkflowNotification {
        result_id: SurfaceWorkflowResultId,
    },
    AcpPrompt {
        connection_id: SurfaceConnectionId,
        session_id: NonEmptyText,
        inbound_seq: SequenceNumber,
        rpc_request_id: AcpRequestId,
    },
    JsonlThreadTurn {
        connection_id: SurfaceConnectionId,
        rpc_id_digest: Sha256Digest,
        legacy_turn_id: LegacyTurnId,
    },
    JsonlStatelessSubmit {
        connection_id: SurfaceConnectionId,
        rpc_id_digest: Sha256Digest,
    },
    RuntimeWorkflowResult {
        result_id: SurfaceWorkflowResultId,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OperationIngressCorrelation {
    TuiUser,
    Headless,
    TuiWorkflowNotification {
        result_id: SurfaceWorkflowResultId,
    },
    AcpPrompt {
        session_id: NonEmptyText,
        inbound_seq: SequenceNumber,
        rpc_request_id: AcpRequestId,
    },
    JsonlThreadTurn {
        rpc_id_digest: Sha256Digest,
        legacy_turn_id: LegacyTurnId,
    },
    JsonlStatelessSubmit {
        rpc_id_digest: Sha256Digest,
    },
}

pub struct SurfaceInternalOriginPermit(());

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum LastUserTurn {
    MostRecent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ManualCompactionReason {
    Manual,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OperationKind {
    UserTurn,
    GoalRun {
        goal_id: SurfaceGoalId,
        goal_run_id: SurfaceGoalRunId,
        initial_objective_revision: GoalObjectiveRevision,
    },
    ManualCompaction {
        reason: ManualCompactionReason,
    },
    Backtrack {
        target: LastUserTurn,
    },
    StandaloneWorkflow {
        workflow: SurfaceCatalogEntryId,
    },
    WorkflowResultFollowup {
        result_id: SurfaceWorkflowResultId,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum BusyDisposition {
    Queue,
    NotAdmittedImmediately,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum InterruptSettlement {
    SuspendUntilExplicitControl,
    TerminalizeCancelledAtInterruptedStopUnlessResumeQueued,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum LegacyVisibility {
    PublishAfterAdmitted,
    JsonlBindingsResolvedBeforeTurnStarted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum NonReplayableReason {
    HistoryDisabled,
    Redacted,
    SecretInput,
    Missing,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReplayabilityRequest {
    CaptureReplayableCapsule,
    NonReplayable { reason: NonReplayableReason },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OperationRequestIntent {
    pub correlation: OperationIngressCorrelation,
    pub kind: OperationKind,
    pub input: Option<SurfaceInputRequest>,
    pub replayability: ReplayabilityRequest,
    pub settings_preparation: OperationSettingsPreparation,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OperationIntent {
    pub origin: OperationOrigin,
    pub kind: OperationKind,
    pub initial_replayability: Replayability,
    pub busy_disposition: BusyDisposition,
    pub interrupt_settlement: InterruptSettlement,
    pub legacy_visibility: LegacyVisibility,
    pub settings_revision: SettingsRevision,
    pub policy_epoch: PolicyEpoch,
    pub required_capabilities: Set<SurfaceCapability>,
    pub capability_fingerprint: Sha256Digest,
    pub settings_receipt: OperationSettingsPreparationReceipt,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OperationSettingsPreparation {
    UseCurrent {
        expected_settings_revision: SettingsRevision,
        expected_policy_epoch: PolicyEpoch,
    },
    ApplyThreadOverridesBeforeRequested {
        expected_settings_revision: SettingsRevision,
        expected_policy_epoch: PolicyEpoch,
        patches: NonEmptyVec<RuntimeSettingsPatch>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OperationSettingsPreparationReceipt {
    Current {
        settings_revision: SettingsRevision,
        policy_epoch: PolicyEpoch,
    },
    ThreadOverridesCommitted {
        previous_settings_revision: SettingsRevision,
        settings_revision: SettingsRevision,
        policy_epoch: PolicyEpoch,
        patches_digest: Sha256Digest,
        host_commit_id: SurfaceCommitId,
        thread_settings_cursor: SurfaceCursor,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Replayability {
    Replayable {
        capsule_digest: Sha256Digest,
        request: Option<SurfaceInputRequest>,
        request_digest: Option<Sha256Digest>,
        cwd: CanonicalPath,
        workspace_roots: Vec<CanonicalPath>,
        settings_revision: SettingsRevision,
        policy_epoch: PolicyEpoch,
        tool_schema_digest: Sha256Digest,
    },
    NonReplayable {
        reason: NonReplayableReason,
        live_capsule: LiveOperationCapsule,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum LiveOperationCapsule {
    Available { incarnation: SurfaceIncarnation },
    Unavailable,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum StaleLiveCapsuleDescriptor {
    Stale { incarnation: SurfaceIncarnation },
    Unavailable,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum LiveCapsuleStatus {
    Current,
    NotCurrent {
        descriptor: StaleLiveCapsuleDescriptor,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReplayabilityClass {
    Replayable,
    NonReplayable(LiveCapsuleStatus),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FinalizerPhaseClass {
    Admitted,
    SuspendedResumeStarting { generation_id: SurfaceGenerationId },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum AdmittedInput {
    PendingUser {
        item_id: SurfaceItemId,
        presentation: SurfaceInputPresentation,
        correlation_id: SurfaceInputCorrelationId,
    },
    NotApplicable,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ReservationLease {
    pub lease_id: SurfaceAdmissionLeaseId,
    pub operation_id: SurfaceOperationId,
    pub reservation_sequence: SequenceNumber,
    pub issuing_host_incarnation: HostIncarnation,
    pub issued_at: MonotonicInstant,
    duration: DurationMillis,
}

impl ReservationLease {
    pub(crate) fn new(
        lease_id: SurfaceAdmissionLeaseId,
        operation_id: SurfaceOperationId,
        reservation_sequence: SequenceNumber,
        issuing_host_incarnation: HostIncarnation,
        issued_at: MonotonicInstant,
    ) -> Self {
        Self {
            lease_id,
            operation_id,
            reservation_sequence,
            issuing_host_incarnation,
            issued_at,
            duration: DurationMillis::new(SURFACE_RESERVATION_LEASE_MS),
        }
    }

    pub const fn duration(&self) -> DurationMillis {
        self.duration
    }
}

impl<'de> Deserialize<'de> for ReservationLease {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct WireReservationLease {
            lease_id: SurfaceAdmissionLeaseId,
            operation_id: SurfaceOperationId,
            reservation_sequence: SequenceNumber,
            issuing_host_incarnation: HostIncarnation,
            issued_at: MonotonicInstant,
            duration: DurationMillis,
        }

        let wire = WireReservationLease::deserialize(deserializer)?;
        if wire.duration.get() != SURFACE_RESERVATION_LEASE_MS {
            return Err(serde::de::Error::custom(
                "reservation lease duration must be exactly 30000 milliseconds",
            ));
        }
        Ok(Self::new(
            wire.lease_id,
            wire.operation_id,
            wire.reservation_sequence,
            wire.issuing_host_incarnation,
            wire.issued_at,
        ))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OperationPhase {
    Requested,
    Admitted,
    Suspended {
        cause: SuspensionCause,
    },
    Finalizing {
        finalize_intent_id: SurfaceFinalizeIntentId,
    },
    FinalizingDegraded {
        finalize_intent_id: SurfaceFinalizeIntentId,
    },
    Terminal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GenerationPhase {
    Reserved,
    Started,
    Transferred,
    Stopped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TerminalizationCause {
    UserCancel,
    GoalPause,
    HostShutdown,
    ThreadClose,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SuspensionCause {
    Interrupted { generation_id: SurfaceGenerationId },
    RecoveryRequired { generation_id: SurfaceGenerationId },
    ProviderSuspended { generation_id: SurfaceGenerationId },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SuspendedFinalizationCause {
    Terminalization(TerminalizationCause),
    ResumeStartCommitFailure {
        message: SafeDiagnosticText,
    },
    RecoveryAbortNonReplayable {
        last_generation: SurfaceGenerationId,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PendingControlIntent {
    Interrupt {
        generation_fence: SurfaceOperationFence,
    },
    Terminalize {
        operation_id: SurfaceOperationId,
        cause: TerminalizationCause,
    },
    ResumeStarting {
        generation_fence: SurfaceOperationFence,
    },
    ResumeAfterInterruptedStop {
        generation_fence: SurfaceOperationFence,
    },
    BackgroundOnStart {
        operation_id: SurfaceOperationId,
        reservation_sequence: SequenceNumber,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceShutdownReason {
    HostShutdown,
    ThreadClose,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum NotStartedReason {
    ReservationExpired,
    Cancelled { cause: TerminalizationCause },
    Interrupted,
    RuntimeRestart,
    StartCommitFailure { message: SafeDiagnosticText },
    MissingLiveInputCapsule,
    AdmissionRejected { reason: AdmissionRejectionReason },
    Shutdown { reason: SurfaceShutdownReason },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GenerationStopReason {
    Completed {
        status: GenerationCompletionStatus,
    },
    Cancelled {
        cause: TerminalizationCause,
    },
    InterruptedResumable,
    ProviderSuspended,
    RuntimeRestart,
    ProjectionFailure {
        message: SafeDiagnosticText,
    },
    ExecutionFailed {
        class: GenerationExecutionFailureClass,
        message: SafeDiagnosticText,
    },
    Panicked {
        message: SafeDiagnosticText,
    },
    NotStarted {
        reason: NotStartedReason,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GenerationCompletionStatus {
    Success,
    VerificationFailed { message: SafeDiagnosticText },
    BudgetExhausted { budget: OperationBudget },
    Blocked { blocker: BlockerSummary },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GenerationExecutionFailureClass {
    Provider,
    Tool,
    Hook,
    Workflow,
    InputResolution,
    ClientCapabilityUnavailable,
    LegacyApprovalRequired,
    RuntimeInvariant,
    ExternalEffectAmbiguous,
    RemoteResourceCleanupAmbiguous,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GoalOuterTurnOrigin {
    User,
    Resume,
    Continuation,
    WorkflowNotification,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GenerationAttempt {
    Initial,
    RecoveryReplacement,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceGoalGenerationIdentity {
    pub goal_id: SurfaceGoalId,
    pub goal_run_id: SurfaceGoalRunId,
    pub operation_fence: SurfaceOperationFence,
    pub goal_outer_turn_id: SurfaceGoalOuterTurnId,
    pub logical_turn_id: SurfaceTurnId,
    pub canonical_input_item_id: SurfaceItemId,
    pub outer_turn_origin: GoalOuterTurnOrigin,
    pub attempt: GenerationAttempt,
    pub predecessor_fence: Option<SurfaceOperationFence>,
    pub objective_revision: GoalObjectiveRevision,
    pub outer_turn_count: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GenerationStartedWitness {
    pub started_commit_id: SurfaceCommitId,
    pub settings_revision: SettingsRevision,
    pub policy_epoch: PolicyEpoch,
    pub durable_replayability_digest: Sha256Digest,
    pub capability_fingerprint: Sha256Digest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum InputResolutionErrorCode {
    MalformedLegacyTarget,
    StaleCatalog,
    KindMismatch,
    OutsideWorkspace,
    TargetNotFound,
    ReadFailed,
    UnsupportedMime,
    RuntimeUnavailable,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceInputPresentation {
    Visible { text: DisplayText },
    Redacted,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceResolvedInputFact {
    Replayable {
        input: SurfaceInput,
        request_digest: Sha256Digest,
    },
    NonReplayable {
        presentation: SurfaceInputPresentation,
        live_capsule_incarnation: SurfaceIncarnation,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GenerationInputState {
    NotApplicable,
    Pending {
        input_item_id: SurfaceItemId,
        presentation: SurfaceInputPresentation,
