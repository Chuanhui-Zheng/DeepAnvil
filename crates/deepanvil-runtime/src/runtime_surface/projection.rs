use super::identity::{
    ByteCount, ByteOffset, CanonicalMime, CanonicalPath, CanonicalUri, CapabilityRevision,
    ContextRevision, ContextWindowId, DisplayText, GoalCatalogRevision, GoalObjectiveRevision,
    GoalOwnerEpoch, GoalRevision, McpCatalogRevision, NonEmptyText, NonEmptyVec,
    PinnedContextRevision, PinnedContextSourceRevision, PlanRevision, PolicyEpoch,
    SafeDiagnosticText, SequenceNumber, SessionHealthRevision, SessionMetadataRevision,
    SettingsRevision, Sha256Digest, SubagentRevision, SurfaceBackgroundFence,
    SurfaceCapabilityCallId, SurfaceCatalogEntryId, SurfaceCommitId, SurfaceCursor,
    SurfaceFinalizeIntentId, SurfaceGenerationId, SurfaceGoalId, SurfaceGoalIntentId,
    SurfaceGoalOuterTurnId, SurfaceGoalRunId, SurfaceInputCorrelationId, SurfaceInteractionId,
    SurfaceItemId, SurfaceOperationFence, SurfaceOperationId, SurfaceRemoteTerminalId,
    SurfaceRequestId, SurfaceSettlementId, SurfaceStreamId, SurfaceSubagentId, SurfaceTaskId,
    SurfaceThreadId, SurfaceToolCallId, SurfaceTurnId, SurfaceValueError, SurfaceWorkflowFence,
    SurfaceWorkflowResultId, SurfaceWorkflowRunId, TaskRevision, ThreadOwnerEpoch,
    ToolInvocationRevision, UnixMillis, UsageRevision, UuidV7, WorkflowRevision,
};
use super::interaction::{
    DurableInteractionContinuationCapsule, DurableInteractionContinuationDisposition,
    DurableInteractionContinuationIntent, SurfaceSchema, SurfaceToolRequest,
    ToolInvocationCheckpoint,
};
use super::operation::{
    AdmittedInput, FailureClass, FinalizationDegradedCause, GenerationRecord,
    GenerationStartedWitness, GenerationStopReason, InputResolutionErrorCode, OperationBudget,
    OperationFinalizationCause, OperationRecord, OperationTerminal, OperationTerminalRecord,
    PendingControlIntent, SurfaceAgentLoopTurn, SurfaceGoalGenerationIdentity,
    SurfaceInputPresentation, SurfaceResolvedInputFact, SurfaceRuntimeSettings,
    SurfaceSettlementReceipt, SurfaceShutdownReason, SuspendedFinalizationCause, SuspensionCause,
    TerminalizationCause, UsageTotals,
};
use serde::{Deserialize, Deserializer, Serialize};

pub const ACP_CAPABILITY_TEXT_BYTE_LIMIT: usize = 4_194_304;
pub const ACP_CAPABILITY_IDENTIFIER_BYTE_LIMIT: usize = 4_096;
/// Maximum amount of verifier output retained in a durable completion proof.
/// The complete process output remains available in the ordinary event stream;
/// a terminal proof must stay small enough to replay and render predictably.
pub const SURFACE_VERIFICATION_OUTPUT_BYTE_LIMIT: usize = 64 * 1024;
pub const SURFACE_COMPLETION_PROOF_TOOL_RECEIPT_LIMIT: usize = 1_024;
pub const SURFACE_COMPLETION_PROOF_LIMITATION_LIMIT: usize = 16;
pub const SURFACE_COMPLETION_PROOF_TEXT_BYTE_LIMIT: usize = 4_096;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceVerificationResult {
    pub command: NonEmptyText,
    pub success: bool,
    pub exit_code: Option<i32>,
    pub stdout: DisplayText,
    pub stderr: DisplayText,
}

impl SurfaceVerificationResult {
    /// Project the core verifier result into the bounded durable surface form.
    /// The command and status fields are retained exactly; only output is
    /// bounded, with an explicit marker when the surface projection truncates.
    pub fn from_verification(result: &deepanvil_core::verification::VerificationResult) -> Self {
        Self::try_from_verification(result).expect("verifier command must be non-empty")
    }

    pub fn try_from_verification(
        result: &deepanvil_core::verification::VerificationResult,
    ) -> Result<Self, SurfaceValueError> {
        Ok(Self {
            command: NonEmptyText::try_new(result.command.clone())?,
            success: result.success,
            exit_code: result.exit_code,
            stdout: DisplayText::new(bound_completion_output(&result.stdout)),
            stderr: DisplayText::new(bound_completion_output(&result.stderr)),
        })
    }

    pub fn validate(&self) -> Result<(), SurfaceValueError> {
        if self.stdout.as_str().len() > SURFACE_VERIFICATION_OUTPUT_BYTE_LIMIT {
            return Err(SurfaceValueError::TooLong {
                maximum: SURFACE_VERIFICATION_OUTPUT_BYTE_LIMIT,
                observed: self.stdout.as_str().len(),
            });
        }
        if self.stderr.as_str().len() > SURFACE_VERIFICATION_OUTPUT_BYTE_LIMIT {
            return Err(SurfaceValueError::TooLong {
                maximum: SURFACE_VERIFICATION_OUTPUT_BYTE_LIMIT,
                observed: self.stderr.as_str().len(),
            });
        }
        Ok(())
    }
}

fn bound_completion_output(value: &str) -> String {
    if value.len() <= SURFACE_VERIFICATION_OUTPUT_BYTE_LIMIT {
        return value.to_string();
    }

    const MARKER: &str = "\n[output truncated]\n";
    let prefix_limit = SURFACE_VERIFICATION_OUTPUT_BYTE_LIMIT.saturating_sub(MARKER.len());
    let mut prefix_end = prefix_limit.min(value.len());
    while prefix_end > 0 && !value.is_char_boundary(prefix_end) {
        prefix_end -= 1;
    }
    let mut bounded = String::with_capacity(SURFACE_VERIFICATION_OUTPUT_BYTE_LIMIT);
    bounded.push_str(&value[..prefix_end]);
    bounded.push_str(MARKER);
    bounded
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceToolCompletionReceipt {
    pub tool_call_id: SurfaceToolCallId,
    pub terminal: SurfaceToolTerminal,
    pub result_digest: Sha256Digest,
    pub file_change_digest: Option<Sha256Digest>,
}

impl SurfaceToolCompletionReceipt {
    pub fn from_result(result: &SurfaceToolResult) -> Self {
        let result_digest = Sha256Digest::digest(
            serde_json::to_vec(result).expect("surface tool result serializes"),
        );
        let file_change_digest = result.file_change.as_ref().and_then(|change| match change {
            SurfaceFileChange::UnifiedDiff { digest, .. }
            | SurfaceFileChange::Patch { digest, .. } => Some(*digest),
            SurfaceFileChange::PreviewOmitted { .. } => None,
        });
        Self {
            tool_call_id: result.tool_call_id.clone(),
            terminal: result.terminal.clone(),
            result_digest,
            file_change_digest,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceResumeBoundary {
    pub checkpoint_id: NonEmptyText,
    pub checkpoint_digest: Sha256Digest,
}

impl SurfaceResumeBoundary {
    pub fn new(checkpoint_id: impl Into<String>) -> Result<Self, SurfaceValueError> {
        let checkpoint_id = NonEmptyText::try_new(checkpoint_id)?;
        let checkpoint_digest = Sha256Digest::digest(checkpoint_id.as_str().as_bytes());
        Ok(Self {
            checkpoint_id,
            checkpoint_digest,
        })
    }
}

/// The verification truth is explicit: it comes from the verifier's reported
/// success flag, never from assistant text or an exit-code convention.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", content = "result", rename_all = "snake_case")]
pub enum SurfaceCompletionVerification {
    #[default]
    Unverified,
    Failed {
        result: SurfaceVerificationResult,
    },
    Verified {
        result: SurfaceVerificationResult,
    },
}

impl SurfaceCompletionVerification {
    pub fn from_verification(result: SurfaceVerificationResult) -> Self {
        if result.success {
            Self::Verified { result }
        } else {
            Self::Failed { result }
        }
    }

    fn validate(&self) -> Result<(), SurfaceValueError> {
        match self {
            Self::Unverified => Ok(()),
            Self::Failed { result } if result.success => Err(SurfaceValueError::InvalidFormat),
            Self::Verified { result } if !result.success => Err(SurfaceValueError::InvalidFormat),
            Self::Failed { result } | Self::Verified { result } => result.validate(),
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceOperationCompletionProof {
    pub verification: SurfaceCompletionVerification,
    pub tool_receipts: Vec<SurfaceToolCompletionReceipt>,
    pub resume: Option<SurfaceResumeBoundary>,
    pub limitations: Vec<DisplayText>,
}

impl SurfaceOperationCompletionProof {
    pub fn from_verification(result: SurfaceVerificationResult) -> Self {
        Self {
            verification: SurfaceCompletionVerification::from_verification(result),
            ..Self::default()
        }
    }

    pub fn unverified(reason: impl Into<String>) -> Self {
        Self {
            limitations: vec![DisplayText::new(bound_proof_text(&reason.into()))],
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<(), SurfaceValueError> {
        self.verification.validate()?;
        if self.tool_receipts.len() > SURFACE_COMPLETION_PROOF_TOOL_RECEIPT_LIMIT {
            return Err(SurfaceValueError::TooLong {
                maximum: SURFACE_COMPLETION_PROOF_TOOL_RECEIPT_LIMIT,
                observed: self.tool_receipts.len(),
            });
        }
        if self.limitations.len() > SURFACE_COMPLETION_PROOF_LIMITATION_LIMIT {
            return Err(SurfaceValueError::TooLong {
                maximum: SURFACE_COMPLETION_PROOF_LIMITATION_LIMIT,
                observed: self.limitations.len(),
            });
        }
        for limitation in &self.limitations {
            if limitation.as_str().len() > SURFACE_COMPLETION_PROOF_TEXT_BYTE_LIMIT {
                return Err(SurfaceValueError::TooLong {
                    maximum: SURFACE_COMPLETION_PROOF_TEXT_BYTE_LIMIT,
                    observed: limitation.as_str().len(),
                });
            }
        }
        Ok(())
    }
}

fn bound_proof_text(value: &str) -> String {
    if value.len() <= SURFACE_COMPLETION_PROOF_TEXT_BYTE_LIMIT {
        return value.to_string();
    }
    let mut end = SURFACE_COMPLETION_PROOF_TEXT_BYTE_LIMIT;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_string()
}

#[derive(Clone, PartialEq)]
pub enum OperationPatch {
    Requested {
        operation: OperationRecord,
    },
    ReservationQueueChanged {
        operation_id: SurfaceOperationId,
        reservation_sequence: SequenceNumber,
        ready_for_admission: bool,
        queue_position: u32,
    },
    Admitted {
        operation_id: SurfaceOperationId,
        logical_turn_id: SurfaceTurnId,
        input: AdmittedInput,
        first_generation: GenerationRecord,
    },
    InputBindingsResolved {
        fence: SurfaceOperationFence,
        input_item_id: SurfaceItemId,
        fact: SurfaceResolvedInputFact,
    },
    InputBindingsFailed {
        fence: SurfaceOperationFence,
        input_item_id: SurfaceItemId,
        code: InputResolutionErrorCode,
        message: SafeDiagnosticText,
    },
    ControlIntentCommitted {
        operation_id: SurfaceOperationId,
        request_id: SurfaceRequestId,
        intent: PendingControlIntent,
    },
    GenerationReserved {
        generation: GenerationRecord,
    },
    GenerationStarted {
        fence: SurfaceOperationFence,
        witness: GenerationStartedWitness,
    },
    AgentLoopTurnStarted {
        turn: SurfaceAgentLoopTurn,
    },
    ModelRouteSelected {
        fence: SurfaceOperationFence,
        requested_model: NonEmptyText,
        actual_model: NonEmptyText,
        reason: NonEmptyText,
    },
    VerificationStarted {
        fence: SurfaceOperationFence,
        verification_id: UuidV7,
        command: NonEmptyText,
    },
    VerificationCompleted {
        fence: SurfaceOperationFence,
        verification_id: UuidV7,
        result: SurfaceVerificationResult,
    },
    GenerationStopped {
        fence: SurfaceOperationFence,
        reason: GenerationStopReason,
        usage_delta: UsageTotals,
    },
    GenerationTransferred {
        fence: SurfaceOperationFence,
        background_fence: SurfaceBackgroundFence,
        task_id: Option<SurfaceTaskId>,
    },
    Suspended {
        operation_id: SurfaceOperationId,
        cause: SuspensionCause,
    },
    SuspensionRebasedAfterUnstartedResume {
        operation_id: SurfaceOperationId,
        previous_cause: SuspensionCause,
        replacement_fence: SurfaceOperationFence,
        rebased_cause: SuspensionCause,
    },
    RecoveryRequired {
        operation_id: SurfaceOperationId,
        last_generation: SurfaceGenerationId,
    },
    FinalizationStarted {
        operation_id: SurfaceOperationId,
        finalize_intent_id: SurfaceFinalizeIntentId,
        terminal_commit_id: SurfaceCommitId,
        selected_cause: OperationFinalizationCause,
        suspended_cause: Option<SuspendedFinalizationCause>,
        expected_settlements: Vec<SurfaceSettlementId>,
    },
    FinalizationSettlementRecorded {
        operation_id: SurfaceOperationId,
        finalize_intent_id: SurfaceFinalizeIntentId,
        receipt: SurfaceSettlementReceipt,
    },
    FinalizationDegraded {
        operation_id: SurfaceOperationId,
        finalize_intent_id: SurfaceFinalizeIntentId,
        cause: FinalizationDegradedCause,
        last_error: DisplayText,
    },
    Terminal {
        record: OperationTerminalRecord,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceItemOrigin {
    UserInput,
    GoalContinuation,
    WorkflowNotification,
    RuntimeContext,
    ProviderResponse,
    ToolResult,
    HistoryMaterialization,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceUserInputState {
    Pending {
        presentation: SurfaceInputPresentation,
        correlation_id: SurfaceInputCorrelationId,
    },
    Resolved {
        fact: SurfaceResolvedInputFact,
    },
    ResolutionFailed {
        presentation: SurfaceInputPresentation,
        correlation_id: SurfaceInputCorrelationId,
        code: InputResolutionErrorCode,
        message: SafeDiagnosticText,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceAssistantMessageItem {
    pub id: SurfaceItemId,
    pub turn_id: SurfaceTurnId,
    pub text: DisplayText,
    pub pinned: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceAssistantReasoningItem {
    pub id: SurfaceItemId,
    pub turn_id: SurfaceTurnId,
    pub summary: DisplayText,
    pub content: DisplayText,
    pub pinned: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceAssistantPlanItem {
    pub id: SurfaceItemId,
    pub turn_id: SurfaceTurnId,
    pub text: DisplayText,
    /// Where the plan sat in its reply: the byte length of the message text
    /// before it. A plan recorded without it is shown after the message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_offset: Option<ByteOffset>,
    pub pinned: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceItem {
    UserMessage {
        id: SurfaceItemId,
        turn_id: SurfaceTurnId,
        input: SurfaceUserInputState,
        pinned: bool,
        origin: SurfaceItemOrigin,
    },
    SystemMessage {
        id: SurfaceItemId,
        content: DisplayText,
        pinned: bool,
        origin: SurfaceItemOrigin,
    },
    AssistantMessage {
        id: SurfaceItemId,
        turn_id: SurfaceTurnId,
        text: DisplayText,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cut_short: Option<deepanvil_core::conversation::CutShort>,
        pinned: bool,
    },
    AssistantReasoning {
        id: SurfaceItemId,
        turn_id: SurfaceTurnId,
        summary: DisplayText,
        content: DisplayText,
        pinned: bool,
    },
    AssistantPlan {
        id: SurfaceItemId,
        turn_id: SurfaceTurnId,
        text: DisplayText,
        /// Where the plan sat in its reply: the byte length of the message text
        /// before it. A plan recorded without it is shown after the message.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_offset: Option<ByteOffset>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cut_short: Option<deepanvil_core::conversation::CutShort>,
        pinned: bool,
    },
    ToolResultMessage {
        id: SurfaceItemId,
        turn_id: SurfaceTurnId,
        tool_call_id: SurfaceToolCallId,
        content: DisplayText,
        terminal: SurfaceToolTerminal,
        pinned: bool,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ItemRemovalReason {
    Compacted,
    Backtracked,
    ForkExcluded,
    RecoveryRepair,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ItemPatch {
    Added {
        item: SurfaceItem,
    },
    InputResolved {
        item_id: SurfaceItemId,
        fact: SurfaceResolvedInputFact,
    },
    InputResolutionFailed {
        item_id: SurfaceItemId,
        code: InputResolutionErrorCode,
        message: SafeDiagnosticText,
    },
    Removed {
        item_id: SurfaceItemId,
        reason: ItemRemovalReason,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum AssistantChannel {
    Message,
    Reasoning,
    Plan,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceAssistantStreamState {
    Open,
    Completed,
    Discarded,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceAssistantStream {
    pub stream_id: SurfaceStreamId,
    pub fence: SurfaceOperationFence,
    pub turn_id: SurfaceTurnId,
    pub item_id: SurfaceItemId,
    pub channel: AssistantChannel,
    pub next_offset: ByteOffset,
    pub text: DisplayText,
    pub state: SurfaceAssistantStreamState,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceRawToolCall {
    pub id: SurfaceToolCallId,
    pub name: NonEmptyText,
    pub raw_arguments: DisplayText,
    pub arguments_digest: Sha256Digest,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceCompletedModelResponse {
    pub response_id: UuidV7,
    pub turn_id: SurfaceTurnId,
    pub message_item: Option<SurfaceAssistantMessageItem>,
    pub reasoning_item: Option<SurfaceAssistantReasoningItem>,
    pub plan_item: Option<SurfaceAssistantPlanItem>,
    pub tool_calls: Vec<SurfaceRawToolCall>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum AssistantDiscardReason {
    GenerationCancelled,
    GenerationInterrupted,
    ProviderFailed,
    RuntimeRestart,
    ProjectionRepair,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum AssistantPatch {
    StreamOpened {
        stream: SurfaceAssistantStream,
    },
    Delta {
        stream_id: SurfaceStreamId,
        offset: ByteOffset,
        text: DisplayText,
    },
    ResponseCompleted {
        response: SurfaceCompletedModelResponse,
    },
    ResponseKept {
        response: SurfaceCompletedModelResponse,
        reason: deepanvil_core::conversation::CutShort,
    },
    StreamDiscarded {
        stream_id: SurfaceStreamId,
        reason: AssistantDiscardReason,
    },
}

impl AssistantPatch {
    pub(super) fn for_v1_event(&self) -> std::borrow::Cow<'_, Self> {
        match self {
            Self::ResponseKept { response, .. } => {
                std::borrow::Cow::Owned(Self::ResponseCompleted {
                    response: response.clone(),
                })
            }
            patch => std::borrow::Cow::Borrowed(patch),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceFileChange {
    Patch {
        text: DisplayText,
        digest: Sha256Digest,
    },
    UnifiedDiff {
        path: CanonicalPath,
        text: DisplayText,
        digest: Sha256Digest,
    },
    PreviewOmitted {
        path: CanonicalPath,
        input_bytes: ByteCount,
        maximum_bytes: ByteCount,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ToolInvocationStarted {
    Yes,
    No,
    Unknown,
}

/// Version 1 of the durable receipt that closes the pre-side-effect restart
/// window for one stable logical tool invocation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ToolInvocationStartedReceiptV1 {
    invocation_id: SurfaceToolCallId,
    fence: SurfaceOperationFence,
    revision: ToolInvocationRevision,
}

impl ToolInvocationStartedReceiptV1 {
    pub(crate) fn new(
        invocation_id: SurfaceToolCallId,
        fence: SurfaceOperationFence,
        revision: ToolInvocationRevision,
    ) -> Self {
        Self {
            invocation_id,
            fence,
            revision,
        }
    }

    pub fn invocation_id(&self) -> &SurfaceToolCallId {
        &self.invocation_id
    }

    pub fn fence(&self) -> &SurfaceOperationFence {
        &self.fence
    }

    pub const fn revision(&self) -> ToolInvocationRevision {
        self.revision
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ToolInvocationRecoveryDisposition {
    RestartableBeforeInvocation,
    FailClosedStarted,
    FailClosedExecuting,
    FailClosedUnsafe,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PermissionRetryRecoveryDisposition {
    RestartablePreSideEffect,
    FailClosedExecuting,
    FailClosedUnsafe,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ToolTerminalSource {
    Observed,
    CompatibilityRepair,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceToolResultKind {
    Success,
    Failed,
    Denied,
    Cancelled,
    TimedOut,
    InvalidArguments,
    ExternalEffectAmbiguous,
    ObservationUnavailable,
    CleanupAmbiguous,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceToolTerminal {
    pub kind: SurfaceToolResultKind,
    pub source: ToolTerminalSource,
    pub invocation_started: ToolInvocationStarted,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceToolResult {
    pub tool_call_id: SurfaceToolCallId,
    pub name: NonEmptyText,
    pub terminal: SurfaceToolTerminal,
    pub output: Option<DisplayText>,
    pub error: Option<DisplayText>,
    pub exit_code: Option<i32>,
    pub truncated: bool,
    pub file_change: Option<SurfaceFileChange>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceToolViewState {
    Requested,
    Running,
    Completed,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceToolView {
    pub request: SurfaceToolRequest,
    pub state: SurfaceToolViewState,
    pub invocation_started: Option<ToolInvocationStartedReceiptV1>,
    pub arguments_bytes: ByteCount,
    pub output_bytes: ByteCount,
    pub streamed_output: DisplayText,
    pub streamed_output_truncated: bool,
    pub result: Option<SurfaceToolResult>,
    pub capability_calls: Vec<SurfaceCapabilityCall>,
    pub terminal_leases: Vec<SurfaceRemoteTerminalLease>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceCapabilityCallKind {
    ReadTextFile,
    WriteTextFile,
    TerminalCreate,
    TerminalOutput,
    TerminalWaitForExit,
    TerminalKill,
    TerminalRelease,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceTerminalExitStatus {
    pub exit_code: Option<u32>,
    pub signal: Option<NonEmptyText>,
}

macro_rules! bounded_capability_text {
    ($name:ident, $limit:ident, $allow_empty:expr) => {
        #[derive(Clone, Debug, Eq, PartialEq, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn try_new(value: impl Into<String>) -> Result<Self, SurfaceValueError> {
                let value = value.into();
                if (!$allow_empty && value.is_empty()) || value.len() > $limit {
                    return Err(if value.is_empty() {
                        SurfaceValueError::Empty
                    } else {
                        SurfaceValueError::TooLong {
                            maximum: $limit,
                            observed: value.len(),
                        }
                    });
                }
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                Self::try_new(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
            }
        }
    };
}

bounded_capability_text!(AcpCapabilityText, ACP_CAPABILITY_TEXT_BYTE_LIMIT, true);
bounded_capability_text!(
    AcpCapabilityIdentifier,
    ACP_CAPABILITY_IDENTIFIER_BYTE_LIMIT,
    false
);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CapabilityCallResult {
    ReadTextFile {
        content: AcpCapabilityText,
        content_digest: Sha256Digest,
    },
    WriteTextFileAcknowledged,
    TerminalCreated {
        terminal_id: SurfaceRemoteTerminalId,
    },
    TerminalOutputObserved {
        output: AcpCapabilityText,
        truncated: bool,
        exit_status: Option<SurfaceTerminalExitStatus>,
    },
    TerminalExitObserved {
        exit_status: SurfaceTerminalExitStatus,
    },
    TerminalKillAcknowledged,
    TerminalReleaseAcknowledged,
    RemoteError {
        code: AcpCapabilityIdentifier,
        message: SafeDiagnosticText,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExternalEffectKind {
    FileWrite,
    TerminalCreate,
    TerminalKill,
    TerminalRelease,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceCapabilityCallState {
    Prepared,
    DeliveryPossible,
    WrittenAwaitingResponse,
    Completed {
        result: CapabilityCallResult,
        response_digest: Sha256Digest,
    },
    FailedBeforeWrite {
        error: SafeDiagnosticText,
    },
    ObservationUnavailable {
        error: SafeDiagnosticText,
    },
    ExternalEffectAmbiguous {
        effect_kind: ExternalEffectKind,
        error: SafeDiagnosticText,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceCapabilityCall {
    pub call_id: SurfaceCapabilityCallId,
    pub acp_session_id: NonEmptyText,
    pub fence: SurfaceOperationFence,
    pub capability_revision: CapabilityRevision,
    pub policy_epoch: PolicyEpoch,
    pub kind: SurfaceCapabilityCallKind,
    pub arguments_digest: Sha256Digest,
    pub owning_tool_call_id: SurfaceToolCallId,
    pub state: SurfaceCapabilityCallState,
}

