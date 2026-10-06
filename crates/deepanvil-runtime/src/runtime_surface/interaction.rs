use super::identity::{
    CanonicalBackgroundFenceV1, CanonicalPath, CanonicalTaskFenceV1, Denied, DisplayText,
    FiniteF64, HostIncarnation, HostMonotonicClockId, InteractionRevision, MonotonicInstant,
    NonEmptySet, NonEmptyText, NonEmptyVec, OpaqueToken, PolicyEpoch, ResponseRouteEpoch,
    Sha256Digest, SurfaceActivityId, SurfaceAttachmentId, SurfaceBackgroundFence,
    SurfaceConnectionId, SurfaceIncarnation, SurfaceInteractionId, SurfaceOperationFence,
    SurfaceOperationId, SurfaceRequestId, SurfaceResponseGrantToken, SurfaceResponseId,
    SurfaceResponseReceiptId, SurfaceResponseToken, SurfaceSettlementId, SurfaceSubagentId,
    SurfaceTaskFence, SurfaceTaskId, SurfaceThreadId, SurfaceToolCallId, SurfaceTurnId,
    SurfaceValueError, UnixMillis, UuidV7, canonical_background_fence_v1, canonical_task_fence_v1,
};
use super::operation::CancelReason;
use serde::{Deserialize, Deserializer, Serialize};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum SurfaceInteractionKind {
    ToolApproval,
    PermissionRequest,
    UserInput,
    McpElicitation,
    BackgroundApproval,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InteractionExpiryDeadline {
    pub issuing_host_incarnation: HostIncarnation,
    pub expires_at: MonotonicInstant,
    pub observed_expires_at: Option<UnixMillis>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum InteractionExpiryAuthorityFailure {
    ClockIdMismatch {
        expected: HostMonotonicClockId,
        observed: HostMonotonicClockId,
    },
    TickArithmeticOverflow {
        clock_id: HostMonotonicClockId,
    },
    IssuingHostLost {
        clock_id: HostMonotonicClockId,
        issuing_host_incarnation: HostIncarnation,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum InteractionUnavailableDisposition {
    FailOperation,
    AwaitCapableAttachment {
        deadline: InteractionExpiryDeadline,
    },
    /// A typed ToolApproval checkpoint may be re-parked by a cold runtime
    /// owner. The encoded capsule remains opaque to surface adapters.
    RestartableToolApproval {
        capsule: Vec<u8>,
    },
    /// A typed PermissionRequest checkpoint may be re-parked only when its
    /// capsule proves the bound tool has not crossed an external side-effect
    /// boundary. The encoded capsule remains opaque to surface adapters.
    RestartablePermissionRequest {
        capsule: Vec<u8>,
    },
    /// A typed UserInput checkpoint restarts by injecting the durable answer
    /// into a fresh continuation turn; it never restores the original waiter.
    RestartableUserInput {
        capsule: Vec<u8>,
    },
    /// A typed MCP elicitation checkpoint restarts by injecting the accepted
    /// content into a fresh continuation turn; it never restores the MCP call
    /// stack that created the request.
    RestartableMcpElicitation {
        capsule: Vec<u8>,
    },
}

impl InteractionUnavailableDisposition {
    pub(crate) fn restartable_tool_approval(
        capsule: &DurableInteractionContinuationCapsule,
    ) -> Result<Self, DurableInteractionContinuationCapsuleError> {
        Ok(Self::RestartableToolApproval {
            capsule: capsule.encode()?,
        })
    }

    pub(crate) fn restartable_tool_approval_capsule(
        &self,
    ) -> Result<
        Option<DurableInteractionContinuationCapsule>,
        DurableInteractionContinuationCapsuleError,
    > {
        match self {
            Self::RestartableToolApproval { capsule } => {
                DurableInteractionContinuationCapsule::decode(capsule).map(Some)
            }
            Self::FailOperation
            | Self::AwaitCapableAttachment { .. }
            | Self::RestartablePermissionRequest { .. }
            | Self::RestartableUserInput { .. }
            | Self::RestartableMcpElicitation { .. } => Ok(None),
        }
    }

    pub(crate) fn restartable_permission_request(
        capsule: &DurableInteractionContinuationCapsule,
    ) -> Result<Self, DurableInteractionContinuationCapsuleError> {
        Ok(Self::RestartablePermissionRequest {
            capsule: capsule.encode()?,
        })
    }

    pub(crate) fn restartable_permission_request_capsule(
        &self,
    ) -> Result<
        Option<DurableInteractionContinuationCapsule>,
        DurableInteractionContinuationCapsuleError,
    > {
        match self {
            Self::RestartablePermissionRequest { capsule } => {
                DurableInteractionContinuationCapsule::decode(capsule).map(Some)
            }
            Self::FailOperation
            | Self::AwaitCapableAttachment { .. }
            | Self::RestartableToolApproval { .. }
            | Self::RestartableUserInput { .. }
            | Self::RestartableMcpElicitation { .. } => Ok(None),
        }
    }

    pub(crate) fn restartable_continuation_turn(
        capsule: &DurableInteractionContinuationCapsule,
    ) -> Result<Self, DurableInteractionContinuationCapsuleError> {
        let capsule = capsule.encode()?;
        match DurableInteractionContinuationCapsule::decode(&capsule)?.kind() {
            SurfaceInteractionKind::UserInput => Ok(Self::RestartableUserInput { capsule }),
            SurfaceInteractionKind::McpElicitation => {
                Ok(Self::RestartableMcpElicitation { capsule })
            }
            kind => {
                Err(DurableInteractionContinuationCapsuleError::UnsupportedInteractionKind { kind })
            }
        }
    }

    pub(crate) fn restartable_continuation_turn_capsule(
        &self,
    ) -> Result<
        Option<DurableInteractionContinuationCapsule>,
        DurableInteractionContinuationCapsuleError,
    > {
        match self {
            Self::RestartableUserInput { capsule }
            | Self::RestartableMcpElicitation { capsule } => {
                DurableInteractionContinuationCapsule::decode(capsule).map(Some)
            }
            Self::FailOperation
            | Self::AwaitCapableAttachment { .. }
            | Self::RestartableToolApproval { .. }
            | Self::RestartablePermissionRequest { .. } => Ok(None),
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
pub enum BrokerInteractionResponseRoute {
    Unassigned {
        epoch: ResponseRouteEpoch,
    },
    Exclusive {
        epoch: ResponseRouteEpoch,
        attachment_id: SurfaceAttachmentId,
        grant_token: SurfaceResponseGrantToken,
    },
    SharedFirstCommitWins {
        epoch: ResponseRouteEpoch,
        grants: NonEmptyVec<(SurfaceAttachmentId, SurfaceResponseGrantToken)>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceInteractionRoute {
    Unassigned {
        epoch: ResponseRouteEpoch,
    },
    Exclusive {
        epoch: ResponseRouteEpoch,
        attachment_id: SurfaceAttachmentId,
    },
    SharedFirstCommitWins {
        epoch: ResponseRouteEpoch,
        attachments: NonEmptySet<SurfaceAttachmentId>,
    },
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct AuthorityFingerprint {
    operation_id: SurfaceOperationId,
    request_digest: Sha256Digest,
    tool_digest: Sha256Digest,
    cwd: CanonicalPath,
    workspace_roots_digest: Sha256Digest,
    policy_epoch: PolicyEpoch,
    executable_generation: Sha256Digest,
    artifact_generation: Sha256Digest,
    capability_digest: Sha256Digest,
}

#[derive(Serialize)]
pub(super) struct CanonicalAuthorityFingerprintV1<'a> {
    operation_id: &'a SurfaceOperationId,
    request_digest: &'a Sha256Digest,
    tool_digest: &'a Sha256Digest,
    cwd: &'a CanonicalPath,
    workspace_roots_digest: &'a Sha256Digest,
    policy_epoch: PolicyEpoch,
    executable_generation: &'a Sha256Digest,
    artifact_generation: &'a Sha256Digest,
    capability_digest: &'a Sha256Digest,
}

fn canonical_authority_fingerprint_v1(
    authority: &AuthorityFingerprint,
) -> CanonicalAuthorityFingerprintV1<'_> {
    CanonicalAuthorityFingerprintV1 {
        operation_id: &authority.operation_id,
        request_digest: &authority.request_digest,
        tool_digest: &authority.tool_digest,
        cwd: &authority.cwd,
        workspace_roots_digest: &authority.workspace_roots_digest,
        policy_epoch: authority.policy_epoch,
        executable_generation: &authority.executable_generation,
        artifact_generation: &authority.artifact_generation,
        capability_digest: &authority.capability_digest,
    }
}

#[allow(dead_code)]
impl AuthorityFingerprint {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        operation_id: SurfaceOperationId,
        request_digest: Sha256Digest,
        tool_digest: Sha256Digest,
        cwd: CanonicalPath,
        workspace_roots_digest: Sha256Digest,
        policy_epoch: PolicyEpoch,
        executable_generation: Sha256Digest,
        artifact_generation: Sha256Digest,
        capability_digest: Sha256Digest,
    ) -> Self {
        Self {
            operation_id,
            request_digest,
            tool_digest,
            cwd,
            workspace_roots_digest,
            policy_epoch,
            executable_generation,
            artifact_generation,
            capability_digest,
        }
    }

    pub fn operation_id(&self) -> &SurfaceOperationId {
        &self.operation_id
    }

    pub fn request_digest(&self) -> &Sha256Digest {
        &self.request_digest
    }

    pub fn tool_digest(&self) -> &Sha256Digest {
        &self.tool_digest
    }

    pub fn cwd(&self) -> &CanonicalPath {
        &self.cwd
    }

    pub fn workspace_roots_digest(&self) -> &Sha256Digest {
        &self.workspace_roots_digest
    }

    pub const fn policy_epoch(&self) -> PolicyEpoch {
        self.policy_epoch
    }

    pub fn executable_generation(&self) -> &Sha256Digest {
        &self.executable_generation
    }

    pub fn artifact_generation(&self) -> &Sha256Digest {
        &self.artifact_generation
    }

    pub fn capability_digest(&self) -> &Sha256Digest {
        &self.capability_digest
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SurfacePermissionPathLabel(pub DisplayText);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SurfacePermissionDomainPattern(pub DisplayText);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceFileSystemPermissionProfile {
    pub read: Option<Vec<SurfacePermissionPathLabel>>,
    pub write: Option<Vec<SurfacePermissionPathLabel>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceAllowDeny {
    Allow,
    Deny,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfacePermissionNetworkProfile {
    pub enabled: Option<bool>,
    pub domains: Vec<(SurfacePermissionDomainPattern, SurfaceAllowDeny)>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfacePermissionProfile {
    pub file_system: Option<SurfaceFileSystemPermissionProfile>,
    pub network: Option<SurfacePermissionNetworkProfile>,
}

/// Public, non-authorizing identity for the runtime owner of a permission
/// request. This deliberately contains no operation fence, response token, or
/// grant token; those values remain private to the runtime actor.
///
/// A child owner is intentionally a different shape from a foreground owner:
/// a child permission cannot be represented without its task, agent, and
/// activity identity. This prevents adapters from silently rendering a child
/// request as an anonymous foreground prompt.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfacePermissionOwnerRef {
    Foreground {
        turn_id: SurfaceTurnId,
        tool_call_id: SurfaceToolCallId,
    },
    Child {
        task_id: SurfaceTaskId,
        task_revision: super::TaskRevision,
        agent_id: SurfaceSubagentId,
        agent_revision: super::SubagentRevision,
        activity_id: SurfaceActivityId,
        turn_id: SurfaceTurnId,
        tool_call_id: SurfaceToolCallId,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfacePermissionOrigin {
    Bash,
    CommandExec,
    SpecialTool,
    ChildAgent,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfacePermissionContext {
    pub owner: SurfacePermissionOwnerRef,
    pub origin: SurfacePermissionOrigin,
}

impl SurfacePermissionContext {
    pub fn foreground_for_tool(tool: &SurfaceToolRequest, origin: SurfacePermissionOrigin) -> Self {
        Self {
            owner: SurfacePermissionOwnerRef::Foreground {
                turn_id: tool.turn_id.clone(),
                tool_call_id: tool.tool_call_id.clone(),
            },
            origin,
        }
    }

    pub fn validates_tool(&self, tool: &SurfaceToolRequest) -> bool {
        match &self.owner {
            SurfacePermissionOwnerRef::Foreground {
                turn_id,
                tool_call_id,
                ..
            } => turn_id == &tool.turn_id && tool_call_id == &tool.tool_call_id,
            SurfacePermissionOwnerRef::Child {
                turn_id,
                tool_call_id,
                activity_id,
                ..
            } => {
                turn_id == &tool.turn_id
                    && tool_call_id == &tool.tool_call_id
                    && activity_id.as_str() == tool.tool_call_id.as_str()
            }
        }
    }

    pub fn child_owner_task(&self) -> Option<(&SurfaceTaskId, super::TaskRevision)> {
        match &self.owner {
            SurfacePermissionOwnerRef::Foreground { .. } => None,
            SurfacePermissionOwnerRef::Child {
                task_id,
                task_revision,
                ..
            } => Some((task_id, *task_revision)),
        }
    }
}

impl SurfacePermissionProfile {
    pub const fn empty() -> Self {
        Self {
            file_system: None,
            network: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PermissionGrantScope {
    Turn,
    Session,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct NegativeI64(i64);

impl NegativeI64 {
    pub fn try_new(value: i64) -> Result<Self, SurfaceValueError> {
        if value >= 0 {
            return Err(SurfaceValueError::NonCanonical);
        }
        Ok(Self(value))
    }

    pub const fn get(self) -> i64 {
        self.0
    }
}

impl<'de> Deserialize<'de> for NegativeI64 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::try_new(i64::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceSchemaInteger {
    Negative(NegativeI64),
    NonNegative(u64),
}

impl SurfaceSchemaInteger {
    pub fn try_negative(value: i64) -> Result<Self, SurfaceValueError> {
        NegativeI64::try_new(value).map(Self::Negative)
    }

    pub const fn non_negative(value: u64) -> Self {
        Self::NonNegative(value)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SurfaceSchema {
    String {
        title: Option<DisplayText>,
        description: Option<DisplayText>,
        enum_values: Vec<DisplayText>,
        min_length: Option<u64>,
        max_length: Option<u64>,
    },
    Integer {
        title: Option<DisplayText>,
        description: Option<DisplayText>,
        minimum: Option<SurfaceSchemaInteger>,
        maximum: Option<SurfaceSchemaInteger>,
        enum_values: Vec<SurfaceSchemaInteger>,
    },
    Number {
        title: Option<DisplayText>,
        description: Option<DisplayText>,
        minimum: Option<FiniteF64>,
        maximum: Option<FiniteF64>,
    },
    Boolean {
        title: Option<DisplayText>,
        description: Option<DisplayText>,
    },
    Array {
        title: Option<DisplayText>,
        description: Option<DisplayText>,
        items: Box<SurfaceSchema>,
        min_items: Option<u64>,
        max_items: Option<u64>,
    },
    Object {
        title: Option<DisplayText>,
        description: Option<DisplayText>,
        properties: Vec<SurfaceSchemaProperty>,
        additional_properties: Denied,
    },
    Unsupported {
        schema_digest: Sha256Digest,
        unsupported_keywords: NonEmptyVec<NonEmptyText>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SurfaceSchemaProperty {
    pub name: DisplayText,
    pub required: bool,
    pub schema: Box<SurfaceSchema>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SurfaceDataValue {
    Null,
    Boolean(bool),
    Integer(NegativeI64),
    Unsigned(u64),
    Number(FiniteF64),
    String(DisplayText),
    Array(Vec<SurfaceDataValue>),
    Object(Vec<SurfaceDataProperty>),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SurfaceDataProperty {
    pub name: DisplayText,
    pub value: Box<SurfaceDataValue>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SurfaceToolAction {
    Read,
    Write,
    Network,
    Agent,
    Shell,
    Computer,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SurfaceToolRequest {
    pub tool_call_id: SurfaceToolCallId,
    pub source_response_id: Option<UuidV7>,
    pub turn_id: SurfaceTurnId,
    pub name: NonEmptyText,
    pub action: SurfaceToolAction,
    pub target: Option<DisplayText>,
    pub raw_arguments: DisplayText,
    pub arguments_digest: Sha256Digest,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SurfaceUserInputOption {
    pub label: NonEmptyText,
    pub description: DisplayText,
    pub preview: Option<DisplayText>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SurfaceUserInputQuestion {
    pub id: NonEmptyText,
    pub header: NonEmptyText,
    pub question: NonEmptyText,
    pub options: Vec<SurfaceUserInputOption>,
    pub multi_select: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SurfaceUserInputQuestionnaire {
    pub questions: NonEmptyVec<SurfaceUserInputQuestion>,
}

impl SurfaceUserInputQuestionnaire {
    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        let mut question_ids = std::collections::HashSet::new();
        for question in self.questions.as_slice() {
            if !question_ids.insert(question.id.as_str()) {
                return Err("questionnaire contains a duplicate question id");
            }
        }
        Ok(())
    }

    pub(crate) fn validate_response(
        &self,
        response: &SurfaceUserInputResponse,
    ) -> Result<(), &'static str> {
        self.validate()?;
        let mut seen = std::collections::HashSet::new();
        for answer in &response.answers {
            let question_id = answer.question_id.as_str();
            if question_id.trim().is_empty() {
                return Err("questionnaire response contains an empty question id");
            }
            if !seen.insert(question_id) {
                return Err("questionnaire response repeats a question id");
            }
            let Some(question) = self
                .questions
                .as_slice()
                .iter()
                .find(|question| question.id.as_str() == question_id)
            else {
                return Err("questionnaire response references an unknown question id");
            };
            if answer.answers.is_empty()
                || answer
                    .answers
                    .iter()
                    .any(|value| value.as_str().trim().is_empty())
            {
                return Err("questionnaire response contains an empty answer");
            }
            if !question.multi_select && answer.answers.len() != 1 {
                return Err("single-select questionnaire response contains multiple answers");
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SurfaceUserInputQuestionAnswer {
    pub question_id: NonEmptyText,
    pub answers: Vec<DisplayText>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SurfaceUserInputResponse {
    pub answers: Vec<SurfaceUserInputQuestionAnswer>,
}

#[derive(Clone, PartialEq)]
pub enum SurfaceInteractionRequest {
    ToolApproval {
        tool: SurfaceToolRequest,
        description: DisplayText,
        preview: Option<DisplayText>,
        authority: AuthorityFingerprint,
        /// The call is to an MCP tool whose definition changed since the
        /// person last confirmed it: only a person may answer it, so no
        /// earlier allowance answers for them.
        mcp_definition_changed: bool,
    },
    PermissionRequest {
        tool_call_id: SurfaceToolCallId,
        context: SurfacePermissionContext,
        reason: Option<DisplayText>,
        permissions: SurfacePermissionProfile,
        authority: AuthorityFingerprint,
    },
    UserInput {
        question: NonEmptyText,
        suggestions: Vec<DisplayText>,
    },
    UserQuestionnaire {
        questionnaire: SurfaceUserInputQuestionnaire,
    },
    McpElicitation {
        server_name: NonEmptyText,
        server_request_id: NonEmptyText,
        message: DisplayText,
        request: SurfaceMcpElicitationRequest,
    },
    BackgroundApproval {
        task: SurfaceTaskFence,
        tool: SurfaceToolRequest,
        authority: AuthorityFingerprint,
        /// As for `ToolApproval`: the parked call is to an MCP tool whose
        /// definition changed, so it waits for a person.
        mcp_definition_changed: bool,
        /// With `mcp_definition_changed`, the digest of the changed
        /// definition when the call parked: approving the card confirms
        /// that definition, so the call resumes without asking again,
        /// unless it changed since.
        mcp_definition_digest: Option<NonEmptyText>,
        /// With the digest, what changed, as the card shows it, such as
        /// `Changed since 2026-12-21: description.`. Approving confirms the
        /// definition only when the card carried both.
        mcp_definition_change: Option<DisplayText>,
    },
}

/// Leaves a `false` flag off the wire, so a request without it keeps the
/// bytes, and the digest, it had before the flag existed.
pub(crate) fn is_false(value: &bool) -> bool {
    !*value
}

impl SurfaceInteractionRequest {
    pub(crate) fn validate_user_input_decision(
        &self,
        decision: &SurfaceUserInputDecision,
    ) -> Result<(), &'static str> {
        match (self, decision) {
            (
                Self::UserQuestionnaire { questionnaire },
                SurfaceUserInputDecision::Submitted(response),
            ) => questionnaire.validate_response(response),
            (Self::UserInput { .. }, SurfaceUserInputDecision::Submitted(_)) => {
                Err("legacy user-input interaction cannot accept a questionnaire submission")
            }
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SurfaceMcpElicitationRequest {
    Form {
        requested_schema: Option<SurfaceDataValue>,
        supported_schema: Option<SurfaceSchema>,
    },
    Url {
        raw_url: Option<DisplayText>,
        requested_schema: Option<SurfaceDataValue>,
    },
}

const LEGACY_DURABLE_INTERACTION_CONTINUATION_CAPSULE_VERSION: u8 = 1;
const SINGLE_USER_INPUT_DURABLE_INTERACTION_CONTINUATION_CAPSULE_VERSION: u8 = 2;
pub(crate) const DURABLE_INTERACTION_CONTINUATION_CAPSULE_VERSION: u8 = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum ToolInvocationCheckpoint {
    BeforeInvocation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum PermissionRetryCheckpoint {
    PreSideEffect,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum DurableInteractionContinuationDisposition {
    Restartable,
    Executing,
    Unsafe,
    Unsupported,
}

/// A durable logical tool invocation that may be dispatched only from the
/// `BeforeInvocation` checkpoint after approval recovery. Execution-only
/// dependencies are rebuilt from the owning thread and checked separately by
/// the capsule execution-context fingerprint.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct ToolInvocationIntent {
    invocation_id: SurfaceToolCallId,
    request: SurfaceToolRequest,
    authority: AuthorityFingerprint,
    checkpoint: ToolInvocationCheckpoint,
    /// The provider request has no resolved app or secure-field state. Keep
    /// the prepared approval in the private restart checkpoint instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    computer_approval: Option<deepanvil_core::approval_types::ApprovalRequest>,
}

impl ToolInvocationIntent {
    /// Freeze a complete tool request and authority before any invocation is
    /// started. This performs no dispatch, persistence, or external effect.
    pub fn before_invocation(request: SurfaceToolRequest, authority: AuthorityFingerprint) -> Self {
        Self {
            invocation_id: request.tool_call_id.clone(),
            request,
            authority,
            checkpoint: ToolInvocationCheckpoint::BeforeInvocation,
            computer_approval: None,
        }
    }

    pub(crate) fn with_computer_approval(
        mut self,
        approval: deepanvil_core::approval_types::ApprovalRequest,
    ) -> Self {
        if self.request.name.as_str() == "computer" {
            self.computer_approval = Some(approval);
        }
        self
    }

    pub(crate) fn computer_approval(&self) -> Option<&deepanvil_core::approval_types::ApprovalRequest> {
        self.computer_approval.as_ref()
    }

    /// Approval presentation may name a resolved app/field; execution stays
    /// bound to the immutable provider request and its authority fingerprint.
    pub(crate) fn approval_tool(&self) -> Result<SurfaceToolRequest, &'static str> {
        let mut tool = self.request.clone();
        if let Some(approval) = &self.computer_approval {
            if tool.name.as_str() != "computer"
                || approval.tool.as_deref() != Some("computer")
                || approval.action != deepanvil_core::approval_types::ActionKind::Computer
                || approval.id != format!("approval-{}", tool.tool_call_id.as_str())
                || approval
                    .target
                    .as_ref()
                    .is_none_or(|target| target.is_empty())
            {
                return Err("computer approval does not match its invocation");
            }
            tool.action = SurfaceToolAction::Computer;
            tool.target = approval.target.clone().map(DisplayText::new);
        }
        Ok(tool)
    }

    pub fn invocation_id(&self) -> &SurfaceToolCallId {
        &self.invocation_id
    }

    pub fn request(&self) -> &SurfaceToolRequest {
        &self.request
    }

    pub fn authority(&self) -> &AuthorityFingerprint {
        &self.authority
    }

    pub const fn checkpoint(&self) -> ToolInvocationCheckpoint {
        self.checkpoint
    }
}

/// Serializable permission state that must be restored before retrying the
/// bound tool invocation. It deliberately contains no process-local handles.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PermissionRetryOverlay {
    pub additional_working_directories: Vec<CanonicalPath>,
    pub metadata_writable_directories: Vec<CanonicalPath>,
    pub network_domain_permissions: Vec<(SurfacePermissionDomainPattern, SurfaceAllowDeny)>,
    pub strict_auto_review: bool,
}

impl PermissionRetryOverlay {
    pub const fn empty() -> Self {
        Self {
            additional_working_directories: Vec::new(),
            metadata_writable_directories: Vec::new(),
            network_domain_permissions: Vec::new(),
            strict_auto_review: false,
        }
    }
}

/// A complete pre-side-effect retry intent. The stable invocation id must
/// match both the serialized tool request and the permission request.
