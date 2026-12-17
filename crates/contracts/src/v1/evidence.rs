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
    /// One subtotal per credential kind, derived only from physical chat calls.
    pub totals: Vec<ExecutionTotals>,
    pub spans: Vec<ExecutionSpan>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExecutionTotals {
    pub credential_kind: String,
    pub model_calls: i64,
    /// Unknown for calls recorded before generation tracking.
    pub generations: Option<i64>,
    pub incomplete_calls: i64,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub cache_read_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    /// Only missing counters are eligible for estimation.
    pub estimated_input_tokens: Option<i64>,
    pub estimated_output_tokens: Option<i64>,
    pub web_search_requests: Option<i64>,
    pub grounded_prompts: Option<i64>,
    /// Known metered spend, including priced search exactly once.
    pub cost_usd: Option<String>,
    pub web_search_cost_usd: Option<String>,
    pub estimated_cost_usd: Option<String>,
    pub unpriced_calls: i64,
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
