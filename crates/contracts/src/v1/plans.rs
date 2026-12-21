use super::{FailureCode, PositiveInt};
use crate::RunStatus;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PlanState {
    Open,
    Closed,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExecutionPlans {
    pub plans: Vec<PlanSummary>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub next_after: Option<Uuid>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanSummary {
    pub root_id: Uuid,
    pub plan_id: Uuid,
    pub owner_node_id: Uuid,
    pub visible_run_id: Uuid,
    pub active_revision: i64,
    pub state: PlanState,
    pub created_at: String,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub closed_at: Option<String>,
    pub started_stages: i64,
    pub abandoned_stages: Vec<String>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanRevisions {
    pub revisions: Vec<PlanRevisionSummary>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub next_after: Option<i64>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanRevisionSummary {
    pub plan_id: Uuid,
    pub revision: i64,
    pub base_revision: i64,
    pub format_version: i16,
    pub digest: String,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub snapshot_id: Option<Uuid>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub snapshot_digest: Option<String>,
    pub created_at: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanRevision {
    pub summary: PlanRevisionSummary,
    pub stages: Vec<PlanStage>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanStage {
    pub id: String,
    pub tasks: Vec<PlanTask>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanTask {
    pub id: String,
    pub agent: String,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub target: Option<PlanTarget>,
    pub task: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanTarget {
    pub id: Uuid,
    pub version: PositiveInt,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExecutionPlan {
    pub summary: PlanSummary,
    pub revision: PlanRevision,
    pub progress: PlanProgress,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanProgress {
    pub lineage: Vec<Uuid>,
    pub attempts: Vec<PlanAttempt>,
    pub capacity: Vec<PlanBalance>,
    pub reserved_model_calls: i64,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanAttempt {
    pub stage_id: String,
    pub step_id: String,
    pub logical_work_id: Uuid,
    pub started_revision: i64,
    pub group_id: Uuid,
    pub ordinal: i16,
    pub child_node_id: Uuid,
    pub status: RunStatus,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub failure_code: Option<FailureCode>,
    pub pending_input_ids: Vec<Uuid>,
    pub uncertain_operations: Vec<PlanSource>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanBalance {
    pub node_id: Uuid,
    pub dimension: PlanDimension,
    pub ceiling: i64,
    pub consumed: i64,
    pub reserved: i64,
    pub available: i64,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PlanDimension {
    Children,
    Descendants,
    Amendments,
    ModelAttempts,
    ModelTurns,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanSource {
    pub operation_id: Uuid,
    pub source_run_id: Uuid,
}
