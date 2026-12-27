use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    ApplicationId, AttemptId, ProfileId, RunId, RunStatus, SessionId,
    v1::{DroppedSessionFile, Usage},
};

use super::{CapacityCredentialKind, ModelCallUsage};

pub const ADMIN_RUNS_PAGE_MAX: u8 = 100;
pub const ADMIN_RUNS_PAGE_DEFAULT: u8 = 50;

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AdminRunSort {
    #[default]
    Newest,
    Cost,
}

pub struct ListAdminProblemsQuery {
    pub application_id: Option<ApplicationId>,
    pub category: Option<crate::v1::ProblemCategory>,
    pub created_from: Option<DateTime<Utc>>,
    pub created_to: Option<DateTime<Utc>>,
    pub before: Option<(DateTime<Utc>, uuid::Uuid)>,
    pub limit: u8,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminProblem {
    pub application_id: ApplicationId,
    pub application_name: String,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub profile_id: Option<ProfileId>,
    pub category: crate::v1::ProblemCategory,
    /// Most recent original message. May contain user data.
    pub message: String,
    pub count: i64,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    pub first_seen: DateTime<Utc>,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    pub last_seen: DateTime<Utc>,
    /// Up to three distinct reporting runs, newest first.
    pub recent_run_ids: Vec<RunId>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ListAdminProblemsResponse {
    pub problems: Vec<AdminProblem>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub next_before: Option<String>,
}

pub struct ListAdminRunsQuery {
    pub experiment_variant_id: Option<String>,
    pub application_id: Option<ApplicationId>,
    pub status: Option<RunStatus>,
    pub before: Option<RunId>,
    pub after: Option<RunId>,
    pub session_id: Option<SessionId>,
    pub profile_id: Option<ProfileId>,
    pub model: Option<String>,
    pub created_from: Option<DateTime<Utc>>,
    pub created_to: Option<DateTime<Utc>>,
    pub sort: AdminRunSort,
    pub limit: u8,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminRun {
    pub execution_policy_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experiment_variant_id: Option<String>,
    pub id: RunId,
    pub application_id: ApplicationId,
    pub session_id: SessionId,
    pub tenant_id: String,
    pub actor_id: String,
    pub profile_id: Option<ProfileId>,
    pub profile_revision: Option<i32>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub credential: Option<AdminRunCredential>,
    pub status: RunStatus,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub model: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub deadline_ms: Option<i32>,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub deadline_at: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub failure_code: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub failure_message: Option<String>,
    pub attempts_count: i64,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub total_cost_usd: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub total_tokens: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub duration_ms: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub attention: Option<String>,
    pub pending_inputs: Vec<crate::v1::PendingInput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub limit: Option<crate::v1::LimitWait>,
    pub wait_reason: Option<crate::v1::WaitReason>,
    /// Active workflow call for this wait generation.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub waiting_workflow_id: Option<crate::WorkflowId>,
    pub usage: Usage,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub updated_at: String,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub started_at: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub finished_at: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub cancel_requested_at: Option<String>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ListAdminRunsResponse {
    pub runs: Vec<AdminRun>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub next_before: Option<RunId>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AuthorityEvidence {
    pub amend_own_plan: bool,
    pub format_version: i16,
    pub model: String,
    pub model_source: String,
    /// Immediate parent first, ending with the execution root.
    pub ancestors: Vec<uuid::Uuid>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminWorkflowStep {
    pub root_id: uuid::Uuid,
    pub workflow_id: crate::WorkflowId,
    pub path: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct UnavailableToolCounts {
    pub not_offered: u64,
    pub not_permitted: u64,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminRunDetail {
    /// Counts of per-user gateway tools unavailable at admission.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub unavailable_tools: Option<UnavailableToolCounts>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub workflow_step: Option<AdminWorkflowStep>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authority: Option<AuthorityEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledger: Option<crate::v1::ExecutionResources>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub charges: Vec<ProviderCharge>,
    #[serde(flatten)]
    pub run: AdminRun,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub provider_detail: Option<ProviderFailureDetail>,
    pub application_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<crate::v1::DefinitionIdentity>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<uuid::Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team: Option<AdminTeamRun>,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub attention_at: Option<String>,
    pub attempts: Vec<AdminRunAttempt>,
    pub last_event_seq: i32,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub last_event_type: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub last_event_at: Option<String>,
    pub events_purged: bool,
    pub token_totals: ModelCallUsage,
    pub input: Value,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub instructions: Option<Value>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub result: Option<Value>,
    /// Most recent workspace export that dropped files.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub workspace_drops: Option<WorkspaceDropReport>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct WorkspaceDropReport {
    pub files: Vec<DroppedSessionFile>,
    /// Further dropped files beyond the reporting limit.
    pub omitted: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ProviderFailureDetail {
    pub provider: String,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub error_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub message: Option<String>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminRunCredential {
    pub name: String,
    pub kind: CapacityCredentialKind,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminRunAttempt {
    pub id: AttemptId,
    pub worker_id: String,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    pub started_at: DateTime<Utc>,
    #[cfg_attr(feature = "openapi", schema(required = true, value_type = Option<String>, format = DateTime))]
    pub ended_at: Option<DateTime<Utc>>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub outcome: Option<AdminRunAttemptOutcome>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AdminRunAttemptOutcome {
    Succeeded,
    Failed,
    Cancelled,
    Superseded,
    NeedsAttention,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminRunEvent {
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 1))]
    pub v: u8,
    pub run_id: RunId,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub seq: i32,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub at: String,
    /// Event name, such as `context.compacted`.
    pub r#type: String,
    pub payload: Value,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminRunEventPage {
    pub events: Vec<AdminRunEvent>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub next_after: Option<i32>,
}

#[derive(serde::Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminTeamRun {
    pub id: uuid::Uuid,
    pub root_id: uuid::Uuid,
    pub member: String,
    pub turns_left: i32,
    pub limits: crate::v1::TeamLimits,
}

#[derive(Serialize, serde::Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ProviderCharge {
    pub id: uuid::Uuid,
    pub purpose: String,
    pub state: String,
    pub created_at: String,
    pub estimated: bool,
    pub cost_usd: Option<String>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminExecutionPlan {
    pub summary: crate::v1::PlanSummary,
    pub progress: crate::v1::PlanProgress,
    pub history: Vec<AdminPlanRevision>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminPlanRevision {
    pub summary: crate::v1::PlanRevisionSummary,
    pub steps: Vec<AdminPlanStep>,
    pub removed: Vec<String>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminPlanStep {
    pub stage_id: String,
    pub step_id: String,
    pub agent: String,
    pub change: PlanChange,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PlanChange {
    Added,
    Changed,
    Unchanged,
    Frozen,
}
