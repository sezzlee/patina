use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use super::{InvalidWorkflow, MAX_WORKFLOW_PATH_LENGTH, validation::valid_id};
use crate::{
    ProfileId, RunId, WorkflowId,
    v1::{
        ApprovalKind, ApprovalOutcome, FailureCode, GatewayToolApproval, OpaqueId, PositiveInt,
        nullable, present, timestamp,
    },
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkflowFailureCode {
    InvocationFailed,
    BudgetExhausted,
    ToolGatewayUnavailable,
    EvaluationError,
    InvocationLimit,
    ItemLimit,
    DeadlineExceeded,
    Internal,
}

#[derive(Debug, Deserialize, Error, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
#[error("{message}")]
pub struct WorkflowFailure {
    pub code: WorkflowFailureCode,
    pub message: String,
    #[serde(
        default,
        deserialize_with = "optional_path",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub path: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct Workflow {
    pub id: WorkflowId,
    #[serde(deserialize_with = "timestamp")]
    pub deadline_at: String,
    #[serde(deserialize_with = "timestamp")]
    pub created_at: String,
    #[serde(deserialize_with = "timestamp")]
    pub updated_at: String,
    pub last_event_seq: u64,
    pub invocations: WorkflowInvocationCounts,
    pub usage: WorkflowUsage,
    #[serde(flatten)]
    pub status: WorkflowStatus,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkflowStatus {
    Running {},
    Succeeded { result: Value },
    Failed { failure: WorkflowFailure },
    Cancelled {},
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkflowInvocationCounts {
    pub pending: u64,
    pub running: u64,
    pub succeeded: u64,
    pub failed: u64,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowUsage {
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub input_tokens: Option<u64>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub output_tokens: Option<u64>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkflowInvocationStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkflowInvocationFailureCode {
    OutputInvalid,
    ToolOutcomeUncertain,
    Refused,
    Cancelled,
    #[serde(untagged)]
    Run(FailureCode),
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkflowInvocationFailure {
    pub code: WorkflowInvocationFailureCode,
    pub message: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowInvocation {
    #[serde(deserialize_with = "invocation_path")]
    pub path: String,
    pub ordinal: PositiveInt,
    #[serde(deserialize_with = "node_id")]
    pub node_id: String,
    #[serde(deserialize_with = "profile_id")]
    pub profile_id: ProfileId,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub profile_revision: Option<PositiveInt>,
    pub status: WorkflowInvocationStatus,
    pub attempts: u64,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub label: Option<String>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub phase: Option<String>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub run_id: Option<RunId>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub failure: Option<WorkflowInvocationFailure>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ListWorkflowInvocationsResponse {
    pub invocations: Vec<WorkflowInvocation>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub next_after: Option<PositiveInt>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkflowEvent {
    #[serde(deserialize_with = "version")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 1))]
    pub v: u8,
    pub workflow_id: WorkflowId,
    pub seq: PositiveInt,
    #[serde(deserialize_with = "timestamp")]
    pub at: String,
    #[serde(flatten)]
    pub body: WorkflowEventBody,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkflowAnomalyKind {
    RepeatedRequest,
    UnchangedRound,
    RetryStorm,
    CostOutlier,
    DurationOutlier,
    BudgetBurnRate,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all_fields = "camelCase", deny_unknown_fields)]
pub enum WorkflowEventBody {
    #[serde(rename = "approval.requested")]
    ApprovalRequested {
        #[serde(deserialize_with = "invocation_path")]
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "approvalId"))]
        approval_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: OpaqueId,
        kind: ApprovalKind,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        #[cfg_attr(feature = "openapi", schema(required = true))]
        command: Option<String>,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        #[cfg_attr(feature = "openapi", schema(required = true))]
        cwd: Option<String>,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        #[cfg_attr(feature = "openapi", schema(required = true))]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "openapi", schema(rename = "gatewayTool", nullable = false))]
        gateway_tool: Option<GatewayToolApproval>,
        #[cfg_attr(feature = "openapi", schema(rename = "expiresAt", format = DateTime))]
        expires_at: String,
    },
    #[serde(rename = "approval.resolved")]
    ApprovalResolved {
        #[serde(deserialize_with = "invocation_path")]
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "approvalId"))]
        approval_id: Uuid,
        decision: ApprovalOutcome,
    },
    #[serde(rename = "problem.reported")]
    ProblemReported {
        #[serde(deserialize_with = "invocation_path")]
        path: String,
        category: crate::v1::ProblemCategory,
        message: String,
    },
    #[serde(rename = "anomaly.detected")]
    AnomalyDetected {
        kind: WorkflowAnomalyKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path: Option<String>,
        detail: i64,
    },
    #[serde(rename = "workflow.started")]
    Started {},
    #[serde(rename = "invocation.recorded")]
    InvocationRecorded {
        #[serde(deserialize_with = "invocation_path")]
        path: String,
    },
    #[serde(rename = "invocation.started")]
    InvocationStarted {
        #[serde(deserialize_with = "invocation_path")]
        path: String,
        attempt: PositiveInt,
        #[serde(rename = "runId")]
        run_id: RunId,
    },
    #[serde(rename = "invocation.succeeded")]
    InvocationSucceeded {
        #[serde(deserialize_with = "invocation_path")]
        path: String,
        attempt: PositiveInt,
        #[serde(rename = "runId")]
        run_id: RunId,
    },
    #[serde(rename = "invocation.retrying")]
    InvocationRetrying {
        #[serde(deserialize_with = "invocation_path")]
        path: String,
        attempt: PositiveInt,
        code: WorkflowInvocationFailureCode,
    },
    #[serde(rename = "invocation.failed")]
    InvocationFailed {
        #[serde(deserialize_with = "invocation_path")]
        path: String,
        attempt: PositiveInt,
        code: WorkflowInvocationFailureCode,
    },
    #[serde(rename = "workflow.succeeded")]
    Succeeded {},
    #[serde(rename = "workflow.failed")]
    Failed { failure: WorkflowFailure },
    #[serde(rename = "workflow.cancelled")]
    Cancelled {},
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ListWorkflowEventsResponse {
    pub events: Vec<WorkflowEvent>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default, deny_unknown_fields)]
pub struct WorkflowPageQuery {
    pub after: u64,
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 500, default = 200))]
    pub limit: u64,
}

impl Default for WorkflowPageQuery {
    fn default() -> Self {
        Self {
            after: 0,
            limit: 200,
        }
    }
}

impl WorkflowPageQuery {
    pub fn validate(&self) -> Result<(), InvalidWorkflow> {
        if !(1..=500).contains(&self.limit) {
            return Err(InvalidWorkflow {
                path: "limit".into(),
                reason: "expected 1 to 500",
            });
        }
        Ok(())
    }
}

fn version<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u8, D::Error> {
    match u8::deserialize(deserializer)? {
        1 => Ok(1),
        _ => Err(D::Error::custom("expected v: 1")),
    }
}

fn invocation_path<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let path = String::deserialize(deserializer)?;
    if path.is_empty() || path.encode_utf16().count() > MAX_WORKFLOW_PATH_LENGTH {
        return Err(D::Error::custom("invalid invocation path"));
    }
    Ok(path)
}

fn optional_path<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    invocation_path(deserializer).map(Some)
}

fn node_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let id = String::deserialize(deserializer)?;
    if !valid_id(&id) {
        return Err(D::Error::custom("invalid nodeId"));
    }
    Ok(id)
}

fn profile_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<ProfileId, D::Error> {
    let id = ProfileId::deserialize(deserializer)?;
    id.validate().map_err(D::Error::custom)?;
    Ok(id)
}
