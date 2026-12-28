use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, admin::UsdAmount};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgPool, Postgres, Transaction, query_as, query_scalar};
use uuid::Uuid;

use crate::StoreError;

pub async fn application_exists(pool: &PgPool, app: ApplicationId) -> Result<bool, StoreError> {
    Ok(
        query_scalar("SELECT EXISTS (SELECT FROM application WHERE id = $1)")
            .bind(app.0)
            .fetch_one(pool)
            .await?,
    )
}

pub async fn has_monthly_budget(pool: &PgPool, app: ApplicationId) -> Result<bool, StoreError> {
    Ok(
        query_scalar("SELECT monthly_budget_usd IS NOT NULL FROM application WHERE id=$1")
            .bind(app.0)
            .fetch_one(pool)
            .await?,
    )
}

pub async fn find_application_id_by_api_key(
    pool: &PgPool,
    key: &str,
) -> Result<Option<ApplicationId>, StoreError> {
    let hash = hash_api_key(key);
    let application_id = query_scalar::<_, Uuid>(
        "SELECT application_id FROM api_key WHERE hash = $1::bytea AND revoked_at IS NULL",
    )
    .bind(&hash[..])
    .fetch_optional(pool)
    .await?;
    Ok(application_id.map(ApplicationId))
}

pub(crate) fn hash_api_key(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}

#[derive(FromRow, serde::Serialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "These are independent operator policy switches."
)]
pub struct ApplicationRecord {
    pub root_max_children: i32,
    pub root_max_descendants: i32,
    pub root_max_workflow_calls: i32,
    pub root_max_invocations: i32,
    pub root_max_invocation_attempts: i32,
    pub root_max_tasks: i32,
    pub root_max_messages: i32,

    #[sqlx(default)]
    pub root_max_usd: Option<f64>,
    pub root_execution_limit_us: Option<i64>,
    pub root_wall_limit_us: Option<i64>,
    pub root_human_wait_limit_us: Option<i64>,
    pub root_max_depth: Option<i32>,
    pub root_max_parallel: Option<i32>,
    pub root_max_model_attempts: Option<i32>,
    pub root_max_model_turns: Option<i32>,
    #[sqlx(rename = "budget", json(nullable))]
    pub monthly_budget_usd: Option<UsdAmount>,
    // Preserve settings_version across mixed API replicas during rollout.
    execution_policy_version: Option<String>,
    #[sqlx(try_from = "Uuid")]
    pub id: ApplicationId,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub max_active_runs: i32,
    pub max_active_runs_per_tenant: Option<i32>,
    pub max_queued_runs: i32,
    pub max_input_wait_ms: i32,
    pub max_run_mcp_servers: i32,
    pub max_queued_runs_per_tenant: Option<i32>,
    pub max_active_workflow_runs: i32,
    pub weight: i32,
    pub run_quota: Option<i32>,
    pub run_quota_window_seconds: Option<i32>,
    pub event_retention_days: i32,
    pub run_retention_days: i32,
    pub attention_timeout_hours: i32,
    #[serde(skip)]
    pub tool_gateway_name: Option<String>,
    #[serde(skip)]
    pub tool_gateway_url: Option<String>,
    pub max_native_tools: String,
    pub max_web_search: String,
    pub max_gateway_tool_timeout_seconds: i32,
    pub allow_subscription: bool,
    pub allow_approval_forwarding: bool,
    // Activation reads applications at schema 0150, before 0173 adds this column.
    #[sqlx(default)]
    pub gateway_owns_writes: bool,
    pub catalog_management: bool,
    pub box_network_hosts: Vec<String>,
    pub box_network_package_sources: bool,
}

impl ApplicationRecord {
    pub(crate) fn valid_defaults(&self) -> bool {
        self.root_defaults()
            .is_some_and(|d| d.valid() && d.limits.max_depth.is_some_and(|n| n <= 3))
    }

    #[must_use]
    pub fn root_defaults(&self) -> Option<patina_contracts::admin::RootDefaults> {
        self.root_execution_limit_us
            .map(|us| patina_contracts::admin::RootDefaults {
                max_children: Some(self.root_max_children),
                max_descendants: Some(self.root_max_descendants),
                max_workflow_calls: Some(self.root_max_workflow_calls),
                max_invocations: Some(self.root_max_invocations),
                max_invocation_attempts: Some(self.root_max_invocation_attempts),
                max_tasks: Some(self.root_max_tasks),
                max_messages: Some(self.root_max_messages),
                limits: patina_contracts::v1::ResourceLimits {
                    max_usd: self.root_max_usd,
                    execution_ms: Some(us / 1000),
                    wall_ms: self.root_wall_limit_us.map(|v| v / 1000),
                    human_wait_ms: self.root_human_wait_limit_us.map(|v| v / 1000),
                    max_depth: self.root_max_depth,
                    max_parallel: self.root_max_parallel,
                    max_model_attempts: self.root_max_model_attempts,
                    max_model_turns: self.root_max_model_turns,
                },
            })
    }
}

pub(crate) async fn find_application(
    tx: &mut Transaction<'_, Postgres>,
    id: ApplicationId,
) -> Result<Option<ApplicationRecord>, StoreError> {
    Ok(query_as(
        "SELECT *, to_jsonb(monthly_budget_usd::text) AS budget FROM application WHERE id = $1",
    )
    .persistent(false)
    .bind(id.0)
    .fetch_optional(&mut **tx)
    .await?)
}
