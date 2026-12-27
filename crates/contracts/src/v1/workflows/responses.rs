use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use super::{InvalidWorkflow, MAX_WORKFLOW_PATH_LENGTH, validation::valid_id};
use crate::{
    ProfileId, RunId, WorkflowId,
    v1::{FailureCode, PositiveInt, nullable, present, timestamp},
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkflowFailureCode {
    InvocationFailed,
    InvalidWorkflowOutput,
    InvalidToolOutput,
    ToolContractChanged,
    CallDepthExceeded,
    BudgetExhausted,
    LimitWaitExpired,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_root_id: Option<uuid::Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_node_id: Option<uuid::Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_resource_limits: Option<crate::v1::ResourceLimits>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_limits: Option<super::WorkflowLimits>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_on: Option<crate::v1::LimitReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spend: Option<crate::v1::ExecutionSpend>,
    pub execution_policy_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experiment_variant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition: Option<crate::v1::DefinitionIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_digest: Option<String>,
    pub id: WorkflowId,
    /// Effective deadline including human input waits. While paused, this advances with the clock.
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

/// The same terminal projection is returned to chat and SDK callers.
#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkflowOutcome {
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
    BudgetExhausted,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<WorkflowTarget>,
    #[serde(
        default,
        deserialize_with = "profile_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub profile_id: Option<ProfileId>,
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
    pub pending_inputs: Vec<crate::v1::PendingInput>,
    /// Named gateway tools unavailable to this agent at admission.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable_tools: Vec<crate::v1::UnavailableTool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub wait_reason: Option<crate::v1::WaitReason>,
    /// Active workflow call for this wait generation.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub waiting_workflow_id: Option<crate::WorkflowId>,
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
    #[serde(rename = "plan.created")]
    PlanCreated {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
    },
    #[serde(rename = "plan.amended")]
    PlanAmended {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "previousRevision"))]
        previous_revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "affectedStepIds"))]
        affected_step_ids: Vec<String>,
        #[cfg_attr(feature = "openapi", schema(rename = "reservedBefore"))]
        reserved_before: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "reservedAfter"))]
        reserved_after: i64,
    },
    #[serde(rename = "plan.stage.started")]
    PlanStageStarted {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "stageId"))]
        stage_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "groupId"))]
        group_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "stepIds"))]
        step_ids: Vec<String>,
    },
    #[serde(rename = "plan.step.completed")]
    PlanStepCompleted {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "stepId"))]
        step_id: String,
        outcome: crate::RunStatus,
        #[cfg_attr(feature = "openapi", schema(rename = "failureCode"))]
        failure_code: Option<crate::v1::FailureCode>,
    },
    #[serde(rename = "plan.completed")]
    PlanCompleted {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "lastSuccessfulRevision"))]
        last_successful_revision: i64,
    },
    #[serde(rename = "plan.abandoned")]
    PlanAbandoned {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        reason: String,
    },
    #[serde(rename = "plan.cancelled")]
    PlanCancelled {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        reason: String,
    },
    #[serde(rename = "plan.needs_attention")]
    PlanNeedsAttention {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "stepId"))]
        step_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "operationId"))]
        operation_id: Option<Uuid>,
    },
    #[serde(rename = "input.requested")]
    InputRequested {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "inputId"))]
        input_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: Uuid,
        source: crate::v1::InputSource,
        kind: crate::v1::InputKind,
        #[cfg_attr(feature = "openapi", schema(rename = "expiresAt"))]
        expires_at: String,
    },
    #[serde(rename = "input.resolved")]
    InputResolved {
        path: String,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: crate::RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "inputId"))]
        input_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: Uuid,
        source: crate::v1::InputSource,
        kind: crate::v1::InputKind,
        resolution: crate::v1::InputResolution,
        #[cfg_attr(feature = "openapi", schema(rename = "resolvedAt"))]
        resolved_at: String,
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
    Started {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        definition: Option<crate::v1::DefinitionIdentity>,
        #[serde(
            default,
            rename = "snapshotDigest",
            skip_serializing_if = "Option::is_none"
        )]
        snapshot_digest: Option<String>,
    },
    #[serde(rename = "invocation.recorded")]
    InvocationRecorded {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target: Option<WorkflowTarget>,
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
                reason: "expected 1 to 500".into(),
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
fn profile_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<ProfileId>, D::Error> {
    let id = ProfileId::deserialize(deserializer)?;
    id.validate().map_err(D::Error::custom)?;
    Ok(Some(id))
}
#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "kind",
    rename_all = "lowercase",
    rename_all_fields = "camelCase"
)]
pub enum WorkflowTarget {
    Agent {
        agent: crate::v1::DefinitionIdentity,
        profile: crate::v1::ProfileBinding,
    },
    Tool {
        #[cfg_attr(feature = "openapi", schema(rename = "sourceId"))]
        source_id: String,
        name: String,
        effect: crate::v1::GatewayEffect,
        #[cfg_attr(feature = "openapi", schema(rename = "schemaDigest"))]
        schema_digest: String,
        generation: i64,
    },
}
