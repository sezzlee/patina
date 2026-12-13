use serde::{Deserialize, Serialize};

use super::SubmissionDigest;
use crate::{AttemptId, ProfileId, RunId, RunStatus, SessionId};

#[derive(Clone, Copy, Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidRequest,
    Unauthenticated,
    Forbidden,
    NotFound,
    Conflict,
    CursorExpired,
    IdempotencyConflict,
    SessionBusy,
    UnsupportedCapability,
    CapacityExceeded,
    QuotaExceeded,
    AllowanceExhausted,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, format = DateTime))]
    pub resets_at: Option<String>,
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
    native_resume: bool,
    artifacts: bool,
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
    pub id: RunId,
    pub session_id: SessionId,
    pub profile_id: ProfileId,
    pub profile_revision: i32,
    pub usage: RunUsage,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub updated_at: String,
    #[serde(flatten)]
    pub outcome: RunOutcome,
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
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RunOutcome {
    Queued,
    Running,
    WaitingApproval,
    WaitingMcpTask,
    Recovering,
    NeedsAttention { attention: Attention },
    Succeeded { result: RunResult },
    Failed { failure: RunFailure },
    Cancelled,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Attention {
    RecoveryUnsupported,
    ToolOutcomeUncertain,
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        redacted: Option<RedactedRunResult>,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RedactedRunResult {
    pub text_bytes: u32,
    pub citation_count: u32,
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
    /// The provider's final answer did not match the requested output schema.
    OutputSchemaMismatch,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FailureCode {
    ImageUrlUnsupported,
    ProviderTimeout,
    ProviderRateLimited,
    ProviderAuthExpired,
    ProviderUnavailable,
    #[serde(alias = "output_schema_mismatch")]
    ProviderError,
    AdapterCrashed,
    DeadlineExceeded,
    QueueTimeout,
    Interrupted,
    AttentionExpired,
    UnsupportedCapability,
    ToolGatewayUnavailable,
    // Read compatibility for rows a pre-0013 worker may still write during a rollout.
    #[serde(alias = "sandbox_start_failed")]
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
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub capacity: Option<BlockedCapacity>,
    pub events: SubmissionEvents,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubmissionEvents {
    pub last_event_seq: i32,
    pub available: bool,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum DispatchCapacity {
    Unblocked { state: Unblocked },
    Blocked(BlockedCapacity),
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Unblocked {
    Unblocked,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct BlockedCapacity {
    pub state: BlockedReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, format = DateTime))]
    pub retry_at: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum BlockedReason {
    ProviderCapacity,
    ProviderCooldown,
    ProviderAuthRequired,
    RunnerCapacity,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunAccounting {
    pub run_id: RunId,
    pub revision: i64,
    pub allocation_revision: i64,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub resets_at: String,
    pub declared_provider_overshoot: i64,
    #[cfg_attr(feature = "openapi", schema(pattern = "^(0|[1-9][0-9]*)$"))]
    pub observed_provider_overshoot: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub capacity: Option<DispatchCapacity>,
    #[serde(flatten)]
    pub state: AccountingState,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "status",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum AccountingState {
    Reserved {
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "attemptId", schema_with = null_schema)
        )]
        attempt_id: (),
        held: i64,
    },
    Executing {
        #[cfg_attr(feature = "openapi", schema(rename = "attemptId"))]
        attempt_id: AttemptId,
        held: i64,
    },
    Pending {
        #[cfg_attr(feature = "openapi", schema(rename = "attemptId"))]
        attempt_id: AttemptId,
        held: i64,
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "reviewAt", format = DateTime)
        )]
        review_at: String,
    },
    Released {
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "attemptId", schema_with = null_schema)
        )]
        attempt_id: (),
        committed: i64,
    },
    Settled {
        #[cfg_attr(feature = "openapi", schema(rename = "attemptId"))]
        attempt_id: AttemptId,
        committed: i64,
    },
    Unresolved {
        #[cfg_attr(feature = "openapi", schema(rename = "attemptId"))]
        attempt_id: AttemptId,
        committed: i64,
    },
}

#[cfg(feature = "openapi")]
fn null_schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
    use utoipa::openapi::{ObjectBuilder, schema::Type};

    ObjectBuilder::new().schema_type(Type::Null).into()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{RunResult, WebCitation};

    #[test]
    fn run_result_text_omits_empty_citations() {
        let plain = RunResult::Text {
            text: "hello".into(),
            citations: Vec::new(),
            redacted: None,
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
            redacted: None,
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
