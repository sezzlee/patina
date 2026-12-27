use serde::{Deserialize, Serialize};

use super::SubmissionDigest;
use crate::{ProfileId, RunId, RunStatus, SessionId};

#[derive(Clone, Copy, Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// Per-user gateway admission is disabled or the registration is static.
    GatewayCatalogDisabled,
    /// Open gateway executions must finish before switching catalog modes.
    GatewayCatalogDrainRequired,
    /// The per-user registration requires toolGateway.catalogDigest.
    GatewayCatalogDigestMissing,
    /// The supplied digest is not 64 lowercase hexadecimal digits.
    GatewayCatalogDigestInvalid,
    /// The listing, confirmation or registration changed before admission.
    GatewayCatalogMismatch,
    /// Discovery or confirmation failed, or a definition was invalid.
    GatewayCatalogListingFailed,
    /// Discovery exceeded a page, tool, byte or time budget.
    GatewayCatalogLimitExceeded,
    /// Workflows cannot use per-user gateway catalogs.
    GatewayCatalogUnsupported,
    /// A named tool was unavailable and requireGatewayTools was true.
    GatewayToolsUnavailable,
    CatalogArchived,
    CatalogVersionConflict,
    InvalidRequest,
    Unauthenticated,
    Forbidden,
    AuthorityExceeded,
    CallCycle,
    CallDepthExceeded,
    AllocationExceeded,
    PlanLimitExceeded,
    ExecutionStopped,
    NotFound,
    Conflict,
    OwnedByPlugin,
    CursorExpired,
    IdempotencyConflict,
    SessionBusy,
    UnsupportedCapability,
    CapacityExceeded,
    QuotaExceeded,
    ApplicationBudgetExhausted,
    Internal,
    Unavailable,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ErrorResponse {
    pub code: ErrorCode,
    pub message: String,
    pub request_id: uuid::Uuid,
    /// The run holding the session when the error code is `session_busy`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub run_id: Option<RunId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, format = DateTime))]
    pub resets_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub details: Option<ErrorDetails>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum ErrorDetails {
    PlanLimitExceeded(PlanLimitExceeded),
    GatewayToolsUnavailable {
        #[serde(rename = "unavailableTools")]
        unavailable_tools: Vec<UnavailableTool>,
    },
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct UnavailableTool {
    pub name: String,
    pub reason: UnavailableToolReason,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum UnavailableToolReason {
    NotOffered,
    NotPermitted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, thiserror::Error)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
#[error("The workflow plan exceeds {limit} at {path}.")]
pub struct PlanLimitExceeded {
    pub limit: &'static str,
    /// Null if the worst-case count overflows.
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub bound: Option<PlanBound>,
    pub effective_limit: usize,
    /// JSON Pointer relative to the resolved workflow definition.
    pub path: String,
}

/// Counts outside the safe JavaScript integer range use decimal strings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum PlanBound {
    Count(usize),
    Decimal(String),
}

impl From<usize> for PlanBound {
    fn from(count: usize) -> Self {
        if count > 9_007_199_254_740_991 {
            Self::Decimal(count.to_string())
        } else {
            Self::Count(count)
        }
    }
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ProfileList {
    pub profiles: Vec<ProfileSummary>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ProfileSummary {
    pub id: ProfileId,
    pub revision: i32,
    pub kind: AdapterKind,
    pub display_name: String,
    pub state: ProfileState,
    pub availability: Availability,
    pub capabilities: Capabilities,
    pub limit_enforcement: LimitEnforcement,
    pub models: ProfileModels,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AdapterKind {
    Agent,
    Model,
}

#[derive(Clone, Copy, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ProfileState {
    Configured,
    AuthRequired,
    Healthy,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    Available,
    Unavailable,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::struct_excessive_bools,
    reason = "The wire contract has independent capability flags"
)]
pub struct Capabilities {
    text_streaming: bool,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub image_input: bool,
    pub tools: bool,
    approvals: bool,
    pub structured_output: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Enforcement {
    ProviderEnforced,
    WorkerEnforcedBounded,
    Unsupported,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LimitEnforcement {
    pub deadline_ms: Enforcement,
    pub max_output_tokens: Enforcement,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ProfileModels {
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub default: Option<String>,
    pub allowed: Vec<String>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SessionResponse {
    pub agent: super::DefinitionIdentity,
    pub id: SessionId,
    pub profile_id: ProfileId,
    pub profile_revision: i32,
    pub tenant_id: String,
    pub actor_id: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SessionDeletionState {
    Blocked,
    Removed,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum SessionDeletionReceipt {
    Session {
        #[cfg_attr(feature = "openapi", schema(rename = "sessionId"))]
        session_id: SessionId,
        state: SessionDeletionState,
    },
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunAccepted {
    /// Named per-user gateway tools unavailable at admission, sorted by name.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub unavailable_tools: Option<Vec<UnavailableTool>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub execution_root_id: Option<uuid::Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub execution_node_id: Option<uuid::Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub effective_resource_limits: Option<super::ResourceLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub resources: Option<super::ResourceSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub exhaustion: Option<super::Exhaustion>,
    pub execution_policy_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experiment_variant_id: Option<String>,
    pub run_id: RunId,
    pub session_id: SessionId,
    pub profile_id: ProfileId,
    pub profile_revision: i32,
    pub status: RunStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub receipt: Option<SubmissionReceipt>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunMessageReceipt {
    pub run_id: RunId,
    pub message_id: crate::RunMessageId,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub sequence: i32,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub accepted_at: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubmissionReceipt {
    pub session_id: SessionId,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[!-~]{1,255}$"))]
    pub idempotency_key: String,
    pub run_id: RunId,
    pub digest: SubmissionDigest,
    pub profile_id: ProfileId,
    pub profile_revision: i32,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub accepted_at: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunResponse {
    /// Named per-user gateway tools unavailable at admission, sorted by name.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub unavailable_tools: Option<Vec<UnavailableTool>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub execution_root_id: Option<uuid::Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub execution_node_id: Option<uuid::Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub effective_resource_limits: Option<super::ResourceLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub resources: Option<super::ResourceSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub exhaustion: Option<super::Exhaustion>,
    pub execution_policy_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experiment_variant_id: Option<String>,
    pub id: RunId,
    pub session_id: SessionId,
    pub profile_id: ProfileId,
    pub profile_revision: i32,
    pub usage: RunUsage,
    pub anomalies: Vec<RunAnomaly>,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub updated_at: String,
    #[serde(flatten)]
    pub outcome: RunOutcome,
}

pub use super::WorkflowAnomalyKind as RunAnomalyKind;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AnomalyAction {
    Report,
    Warn,
    Stop,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunAnomaly {
    pub kind: RunAnomalyKind,
    pub action: AnomalyAction,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub first_seq: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub count: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub last_step: i64,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunUsage {
    #[serde(flatten)]
    pub usage: Usage,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<i64>, minimum = 0))]
    pub cached_input_tokens: Option<Option<i64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<i64>, minimum = 0))]
    pub reasoning_tokens: Option<Option<i64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<String>))]
    pub cost_usd: Option<Option<String>>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunModelCallUsage {
    pub cached_input_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub cost_usd: Option<String>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "status",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum RunOutcome {
    Queued {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "pendingInputs", required = false)
        )]
        pending_inputs: Vec<super::PendingInput>,
    },
    Running {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "pendingInputs", required = false)
        )]
        pending_inputs: Vec<super::PendingInput>,
    },
    Waiting {
        #[cfg_attr(feature = "openapi", schema(rename = "waitReason"))]
        wait_reason: super::WaitReason,
        /// Active workflow call for this wait generation.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "waitingWorkflowId", nullable = false)
        )]
        waiting_workflow_id: Option<crate::WorkflowId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        limit: Option<super::LimitWait>,
        #[cfg_attr(feature = "openapi", schema(rename = "pendingInputs"))]
        pending_inputs: Vec<super::PendingInput>,
    },
    NeedsAttention {
        attention: Attention,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "pendingInputs", required = false)
        )]
        pending_inputs: Vec<super::PendingInput>,
    },
    Succeeded {
        result: RunResult,
    },
    Failed {
        failure: RunFailure,
    },
    Cancelled,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Attention {
    RecoveryUnsupported,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct WebCitation {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub cited_text: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunResult {
    Text {
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        citations: Vec<WebCitation>,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunFailure {
    pub code: FailureCode,
    pub message: String,
    /// Further detail about the failure code, where available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub reason: Option<FailureReason>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FailureReason {
    #[serde(alias = "credit")]
    Usd,
    ModelAttempts,
    ModelTurns,
    Wall,
    Execution,
    HumanWait,
    /// The provider's final answer did not match the requested output schema.
    OutputSchemaMismatch,
    /// The execution deadline expired.
    Deadline,
    /// The run exhausted its model call allowance.
    ModelCalls,
    /// The generation or response reached its output limit.
    OutputLimit,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FailureCode {
    ResourceExhausted,
    ExecutionStopped,
    ImageUrlUnsupported,
    ProviderTimeout,
    ProviderRateLimited,
    ProviderAuthExpired,
    ProviderUnavailable,
    UnpricedModel,
    ProviderError,
    DeadlineExceeded,
    QueueTimeout,
    Interrupted,
    AttentionExpired,
    LimitWaitExpired,
    UnsupportedCapability,
    ToolGatewayUnavailable,
    ToolContractChanged,
    InvalidToolOutput,
    AnomalyDetected,
    ModelCallLimitExceeded,
    Internal,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct Usage {
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub input_tokens: Option<i32>,
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub output_tokens: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub observation: Option<UsageObservation>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct UsageObservation {
    source: ObservationSource,
    basis: Basis,
    epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    source_sequence: Option<u64>,
    finality: Finality,
    #[serde(flatten)]
    measurement: Measurement,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
struct ObservationSource {
    adapter_id: String,
    protocol_revision: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
enum Basis {
    ThreadCumulative,
    RunCumulative,
    RequestDelta,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
enum Finality {
    Interim,
    Final,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
enum Measurement {
    Measured {
        coverage: Coverage,
        #[serde(flatten)]
        counters: UsageCounters,
    },
    Estimated {
        coverage: Coverage,
        method: String,
        #[serde(flatten)]
        counters: UsageCounters,
    },
    Unavailable {
        coverage: UnknownCoverage,
        reason: String,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
enum Coverage {
    Complete,
    Partial,
    Unknown,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
enum UnknownCoverage {
    Unknown,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::struct_field_names,
    reason = "The field names match the v1 token counter keys"
)]
struct UsageCounters {
    #[cfg_attr(feature = "openapi", schema(required = true))]
    input_total_tokens: Option<u64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    input_uncached_tokens: Option<u64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    cache_read_tokens: Option<u64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    cache_write_tokens: Option<u64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    output_total_tokens: Option<u64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    reasoning_tokens: Option<u64>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Reconciliation {
    Accepted {
        receipt: SubmissionReceipt,
        #[cfg_attr(feature = "openapi", schema(required = true))]
        snapshot: Option<Box<SubmissionSnapshot>>,
    },
    Absent,
    Conflict,
    Unresolved,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SubmissionSnapshot {
    pub run: RunResponse,
    pub events: SubmissionEvents,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubmissionEvents {
    pub last_event_seq: i32,
    pub available: bool,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{RunResult, WebCitation};

    #[test]
    fn resource_exhaustion_reasons_preserve_failure_codes() {
        for (code, reason) in [
            ("deadline_exceeded", "deadline"),
            ("model_call_limit_exceeded", "model_calls"),
            ("provider_error", "output_limit"),
        ] {
            let wire = json!({"code":code, "message":"Limit reached.", "reason":reason});
            let failure: super::RunFailure = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(json!(failure), wire);
        }
    }

    #[test]
    fn run_result_text_omits_empty_citations() {
        let plain = RunResult::Text {
            text: "hello".into(),
            citations: Vec::new(),
        };
        assert_eq!(
            serde_json::to_value(&plain).unwrap(),
            json!({"kind": "text", "text": "hello"})
        );

        let decoded: RunResult =
            serde_json::from_value(json!({"kind": "text", "text": "legacy"})).unwrap();
        let RunResult::Text {
            text, citations, ..
        } = decoded;
        assert_eq!(text, "legacy");
        assert!(citations.is_empty());

        let cited = RunResult::Text {
            text: "sourced".into(),
            citations: vec![
                WebCitation {
                    url: "https://example.com/a".into(),
                    title: Some("Example A".into()),
                    cited_text: Some("Quoted text".into()),
                },
                WebCitation {
                    url: "https://example.com/b".into(),
                    title: None,
                    cited_text: None,
                },
            ],
        };
        let wire = serde_json::to_value(&cited).unwrap();
        assert_eq!(
            wire,
            json!({
                "kind": "text",
                "text": "sourced",
                "citations": [
                    {
                        "url": "https://example.com/a",
                        "title": "Example A",
                        "citedText": "Quoted text"
                    },
                    {
                        "url": "https://example.com/b"
                    }
                ]
            })
        );
        let round_tripped: RunResult = serde_json::from_value(wire).unwrap();
        let RunResult::Text { citations, .. } = round_tripped;
        assert_eq!(citations.len(), 2);
        assert_eq!(citations[0].cited_text.as_deref(), Some("Quoted text"));
        assert_eq!(citations[1].title, None);
    }
}
