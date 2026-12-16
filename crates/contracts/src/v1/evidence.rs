use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

/// A single consistent, payload-free execution trace. Span IDs are Patina
/// UUIDs. Attribute names follow OpenTelemetry `GenAI` and the patina namespace.
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExecutionTree {
    pub format_version: u32,
    pub root_id: Uuid,
    pub execution_policy_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub experiment_variant_id: Option<String>,
    pub spans: Vec<ExecutionSpan>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExecutionSpan {
    pub id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<Uuid>,
    pub name: String,
    pub attributes: BTreeMap<String, serde_json::Value>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExecutionRoots {
    pub root_ids: Vec<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after: Option<Uuid>,
}
