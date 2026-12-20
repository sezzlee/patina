use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Serialize, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResourceLimits {
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub credit: Option<i64>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub execution_ms: Option<i64>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub wall_ms: Option<i64>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub human_wait_ms: Option<i64>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub max_model_attempts: Option<i32>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub max_model_turns: Option<i32>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub max_depth: Option<i32>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub max_parallel: Option<i32>,
}

impl ResourceLimits {
    #[must_use]
    pub fn valid(&self) -> bool {
        self.credit
            .is_none_or(|v| (1..=1_000_000_000_000).contains(&v))
            && [self.execution_ms, self.wall_ms]
                .into_iter()
                .flatten()
                .all(|v| (1..=9_007_199_254_740_991).contains(&v))
            && self
                .human_wait_ms
                .is_none_or(|v| (0..=9_007_199_254_740_991).contains(&v))
            && [
                self.max_model_attempts,
                self.max_model_turns,
                self.max_parallel,
            ]
            .into_iter()
            .flatten()
            .all(|v| v > 0)
            && self.max_depth.is_none_or(|v| v >= 0)
    }
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ResourceDimension {
    Execution,
    Wall,
    HumanWait,
    Credit,
    ModelAttempts,
    ModelTurns,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ResourceScope {
    Root,
    Node,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FundingMode {
    Metered,
    ServiceFunded,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CounterMode {
    Limited,
    Unmetered,
    Unknown,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct Exhaustion {
    pub dimension: ResourceDimension,
    pub scope: ResourceScope,
    pub limit: i64,
    pub consumed: i64,
    pub remaining: i64,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ResourceTime {
    pub execution_remaining_ms: i64,
    pub wall_remaining_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub human_wait_remaining_ms: Option<i64>,
    pub paused_for_human: bool,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ResourceCredit {
    pub mode: FundingMode,
    pub root_reserved: i64,
    pub root_consumed: i64,
    pub root_pending: i64,
    pub root_available: i64,
    /// Measured usage still to be funded by the next root credit grant.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub outstanding_overshoot: Option<i64>,
    pub local_available: i64,
    pub reserved_for_other_work: i64,
    pub unallocated: i64,
    pub returned: i64,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ResourceWork {
    pub depth: i32,
    pub remaining_depth: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub remaining_children: Option<i64>,
    /// Minimum remaining descendant allowance across this node and its ancestors.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub remaining_descendants: Option<i64>,
    pub model_attempts_mode: CounterMode,
    pub model_turns_mode: CounterMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub remaining_model_attempts: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub remaining_model_turns: Option<i64>,
    pub active_slots: i32,
    pub available_parallel_slots: i32,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ResourceSnapshot {
    pub as_of: String,
    pub revision: i64,
    pub time: ResourceTime,
    pub credit: ResourceCredit,
    pub work: ResourceWork,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub max_output_tokens: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub provider_enforces_output_limit: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub estimated_context_remaining: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub queue_expires_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub wait_reason: Option<String>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExecutionResources {
    /// Lifetime ledger counters, keyed by dimension.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub counters: Option<std::collections::BTreeMap<String, ExecutionCounter>>,
    /// Shared allowance amendment needed by the root, independent of local waits.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub root_limit: Option<super::LimitReason>,
    pub execution_root_id: Uuid,
    pub execution_node_id: Uuid,
    pub effective_resource_limits: ResourceLimits,
    pub resources: ResourceSnapshot,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub exhaustion: Option<Exhaustion>,
    pub outstanding_allocations: Vec<ResourceAllocation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub next_after: Option<Uuid>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ResourceAllocation {
    pub node_id: Uuid,
    pub granted: i64,
    pub returned: i64,
    pub pending: i64,
    pub consumed: i64,
    pub available: i64,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ExecutionCounter {
    pub ceiling: i64,
    pub consumed: i64,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ResumeExecutionReceipt {
    pub execution_root_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub waiting_on_credit: Option<bool>,
}
