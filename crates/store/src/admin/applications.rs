use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, ProfileId,
    admin::{RunQuota, ToolGateway, UpdateApplicationRequest, UsdAmount},
};
use rand::{TryRng, rngs::SysRng};
use sqlx::{FromRow, PgPool, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    applications::hash_api_key,
    sessions::{AdmissionLock, lock_application_for_admission},
};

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

    pub root_credit_limit: Option<i64>,
    pub root_service_limit: Option<i64>,
    pub root_execution_limit_us: Option<i64>,
    pub root_wall_limit_us: Option<i64>,
    pub root_human_wait_limit_us: Option<i64>,
    pub root_max_depth: Option<i32>,
    pub root_max_parallel: Option<i32>,
    pub root_max_model_attempts: Option<i32>,
    pub root_max_model_turns: Option<i32>,
    pub service_input_token_rate: Option<i64>,
    pub service_output_token_rate: Option<i64>,
    #[sqlx(rename = "budget", json(nullable))]
    pub monthly_budget_usd: Option<UsdAmount>,
    pub execution_policy_version: Option<String>,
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
    pub workflow_credit_limit: Option<i64>,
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

#[derive(FromRow)]
pub struct ApiKeyRecord {
    pub id: Uuid,
    pub label: String,
    pub created_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
}

pub enum ApplicationDetail {
    Found {
        application: Box<ApplicationRecord>,
        api_keys: Vec<ApiKeyRecord>,
        profile_ids: Vec<ProfileId>,
    },
    NotFound,
}

pub struct IssuedKey {
    pub api_key: ApiKeyRecord,
    pub secret: String,
}

pub enum RegisterApplication {
    Created(Box<ApplicationRecord>, IssuedKey),
    NameTaken,
    Unavailable,
}

pub enum UpdateApplication {
    Unavailable,
    Conflict,
    Updated(Box<ApplicationRecord>),
    NotFound,
    Invalid(&'static str),
}

pub enum IssueApiKey {
    Issued(IssuedKey),
    ApplicationNotFound,
}

pub enum RevokeApiKey {
    Revoked(ApiKeyRecord),
    NotFound,
}

pub enum ProfileAccess {
    Done,
    ApplicationNotFound,
    ProfileNotFound,
}

pub async fn list_applications(pool: &PgPool) -> Result<Vec<ApplicationRecord>, StoreError> {
    Ok(query_as(
        "SELECT *, to_jsonb(monthly_budget_usd::text) AS budget FROM application ORDER BY name",
    )
    .fetch_all(pool)
    .await?)
}

pub async fn find_application_detail(
    pool: &PgPool,
    id: ApplicationId,
) -> Result<ApplicationDetail, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let Some(application) = find_application(&mut tx, id).await? else {
        return Ok(ApplicationDetail::NotFound);
    };
    let api_keys = query_as(
        "SELECT id, label, created_at, revoked_at FROM api_key
         WHERE application_id = $1 ORDER BY created_at",
    )
    .bind(id.0)
    .fetch_all(&mut *tx)
    .await?;
    let profiles: Vec<String> = query_scalar(
        "SELECT profile_id FROM application_profile WHERE application_id = $1 ORDER BY profile_id",
    )
    .bind(id.0)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(ApplicationDetail::Found {
        application: Box::new(application),
        api_keys,
        profile_ids: profiles.into_iter().map(ProfileId).collect(),
    })
}

pub(crate) async fn find_application(
    tx: &mut Transaction<'_, Postgres>,
    id: ApplicationId,
) -> Result<Option<ApplicationRecord>, StoreError> {
    Ok(query_as(
        "SELECT *, to_jsonb(monthly_budget_usd::text) AS budget FROM application WHERE id = $1",
    )
    .bind(id.0)
    .fetch_optional(&mut **tx)
    .await?)
}

pub async fn register_application(
    pool: &PgPool,
    name: &str,
) -> Result<RegisterApplication, StoreError> {
    let mut tx = pool.begin().await?;
    let application: Option<ApplicationRecord> = query_as(
        "INSERT INTO application (name,execution_policy_version) VALUES ($1,'root-ledger-v2') ON CONFLICT (name) DO NOTHING RETURNING *, to_jsonb(monthly_budget_usd::text) AS budget",
    )
    .bind(name)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(application) = application else {
        return Ok(RegisterApplication::NameTaken);
    };
    if !application.valid_defaults() {
        return Ok(RegisterApplication::Unavailable);
    }
    let IssueApiKey::Issued(key) = insert_key(&mut tx, application.id, "initial").await? else {
        return Err(sqlx::Error::RowNotFound.into());
    };
    tx.commit().await?;
    Ok(RegisterApplication::Created(Box::new(application), key))
}

#[expect(
    clippy::too_many_lines,
    reason = "The version check, fleet barrier and full settings write must commit together"
)]
pub async fn update_application(
    pool: &PgPool,
    id: ApplicationId,
    settings: UpdateApplicationRequest,
) -> Result<UpdateApplication, StoreError> {
    let mut tx = pool.begin().await?;
    lock_application_for_admission(&mut tx, id, AdmissionLock::Exclusive).await?;
    let Some(mut application) = find_application(&mut tx, id).await? else {
        return Ok(UpdateApplication::NotFound);
    };

    if let Some(expected) = &settings.expected_settings_version
        && *expected != application.settings_version()?
    {
        return Ok(UpdateApplication::Conflict);
    }
    let gateway_changed = settings.tool_gateway.is_some();
    if settings.envelope.as_ref().is_some_and(|envelope| {
        envelope
            .box_network_hosts
            .iter()
            .any(|host| patina_contracts::is_model_provider_host(host))
    }) {
        return Ok(UpdateApplication::Invalid("envelope.boxNetworkHosts"));
    }
    if let Some(policy) = settings.execution_policy_version
        && !matches!(
            policy,
            Some(patina_contracts::admin::ExecutionPolicyVersion::RootLedgerV2)
        )
    {
        return Ok(UpdateApplication::Invalid("executionPolicyVersion"));
    }
    let enabling = settings.execution_policy_version.is_some();
    let switching = enabling
        && application.execution_policy_version.as_deref() != Some(crate::execution::AUTHORITY);
    if let Some(mut d) = settings.root_defaults {
        d.limits.max_depth.get_or_insert(3);
        if !d.valid() {
            return Ok(UpdateApplication::Invalid("rootDefaults"));
        }
        application.set_defaults(d);
    }
    application.merge(settings);
    if !application.valid_defaults() {
        return Ok(UpdateApplication::Invalid("rootDefaults"));
    }
    if enabling && !crate::execution::ledger_fleet_ready(&mut tx).await? {
        return Ok(UpdateApplication::Unavailable);
    }
    if switching
        && !super::readiness::blockers(&mut tx, &application)
            .await?
            .is_empty()
    {
        return Ok(UpdateApplication::Invalid("executionPolicyVersion"));
    }
    if let Some(reason) = application.settings_problem() {
        return Ok(UpdateApplication::Invalid(reason));
    }
    if gateway_changed {
        query("SELECT id FROM workflow WHERE application_id = $1 AND rust_owned AND status = 'running'
               AND gateway_fenced_token IS NOT NULL ORDER BY id FOR NO KEY UPDATE")
            .bind(id.0)
            .execute(&mut *tx)
            .await?;
    }

    query(
        "UPDATE application SET
             max_active_runs = $2, max_active_runs_per_tenant = $3,
             max_active_workflow_runs = $4, weight = $5,
             run_quota = $6, run_quota_window_seconds = $7,
             event_retention_days = $8, run_retention_days = $9, attention_timeout_hours = $10,
             tool_gateway_name = $11, tool_gateway_url = $12,
             gateway_registration_generation = gateway_registration_generation + $13::bigint,
             max_native_tools = $14, max_web_search = $15, max_gateway_tool_timeout_seconds = $16,
             allow_subscription = $17, allow_approval_forwarding = $18,
             box_network_hosts = $19, box_network_package_sources = $20,
             max_queued_runs = $21, max_queued_runs_per_tenant = $22, workflow_credit_limit = $23, max_input_wait_ms = $24, catalog_management = $25,
             max_run_mcp_servers = $26, execution_policy_version = $27, monthly_budget_usd = $28::text::numeric,
             root_credit_limit = $29, root_service_limit = $30, root_execution_limit_us = $31,
             root_wall_limit_us = $32, root_human_wait_limit_us = $33,
             root_max_depth = $34, root_max_parallel = $35, root_max_model_attempts = $36,
             root_max_model_turns = $37, service_input_token_rate = $38, service_output_token_rate = $39,
             root_max_children = $40,
             root_max_descendants = $41,
             root_max_workflow_calls = $42,
             root_max_invocations = $43,
             root_max_invocation_attempts = $44,
             root_max_tasks = $45,
             root_max_messages = $46, gateway_owns_writes = $47
         WHERE id = $1",
    )
    .bind(id.0)
    .bind(application.max_active_runs)
    .bind(application.max_active_runs_per_tenant)
    .bind(application.max_active_workflow_runs)
    .bind(application.weight)
    .bind(application.run_quota)
    .bind(application.run_quota_window_seconds)
    .bind(application.event_retention_days)
    .bind(application.run_retention_days)
    .bind(application.attention_timeout_hours)
    .bind(&application.tool_gateway_name)
    .bind(&application.tool_gateway_url)
    .bind(i64::from(gateway_changed))
    .bind(&application.max_native_tools)
    .bind(&application.max_web_search)
    .bind(application.max_gateway_tool_timeout_seconds)
    .bind(application.allow_subscription)
    .bind(application.allow_approval_forwarding)
    .bind(&application.box_network_hosts)
    .bind(application.box_network_package_sources)
    .bind(application.max_queued_runs)
    .bind(application.max_queued_runs_per_tenant)
    .bind(application.workflow_credit_limit)
    .bind(application.max_input_wait_ms)
    .bind(application.catalog_management)
    .bind(application.max_run_mcp_servers)
    .bind(&application.execution_policy_version)
    .bind(application.monthly_budget_usd.as_ref().map(UsdAmount::as_str))
    .bind(application.root_credit_limit)
    .bind(application.root_service_limit)
    .bind(application.root_execution_limit_us)
    .bind(application.root_wall_limit_us)
    .bind(application.root_human_wait_limit_us)
    .bind(application.root_max_depth)
    .bind(application.root_max_parallel)
    .bind(application.root_max_model_attempts)
    .bind(application.root_max_model_turns)
    .bind(application.service_input_token_rate)
    .bind(application.service_output_token_rate)
    .bind(application.root_max_children)
    .bind(application.root_max_descendants)
    .bind(application.root_max_workflow_calls)
    .bind(application.root_max_invocations)
    .bind(application.root_max_invocation_attempts)
    .bind(application.root_max_tasks)
    .bind(application.root_max_messages)
    .bind(application.gateway_owns_writes)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(UpdateApplication::Updated(Box::new(application)))
}

impl ApplicationRecord {
    pub(crate) fn valid_defaults(&self) -> bool {
        self.root_defaults()
            .is_some_and(|d| d.valid() && d.limits.max_depth.is_some_and(|n| n <= 3))
    }

    fn set_defaults(&mut self, d: patina_contracts::admin::RootDefaults) {
        if let Some(limit) = d.max_children {
            self.root_max_children = limit;
        }
        if let Some(limit) = d.max_descendants {
            self.root_max_descendants = limit;
        }
        if let Some(limit) = d.max_workflow_calls {
            self.root_max_workflow_calls = limit;
        }
        if let Some(limit) = d.max_invocations {
            self.root_max_invocations = limit;
        }
        if let Some(limit) = d.max_invocation_attempts {
            self.root_max_invocation_attempts = limit;
        }
        if let Some(limit) = d.max_tasks {
            self.root_max_tasks = limit;
        }
        if let Some(limit) = d.max_messages {
            self.root_max_messages = limit;
        }
        let l = d.limits;
        self.root_credit_limit = l.credit;
        self.root_service_limit = d.service_limit;
        self.service_input_token_rate = d.service_input_token_rate;
        self.service_output_token_rate = d.service_output_token_rate;
        self.root_execution_limit_us = l.execution_ms.map(|v| v * 1000);
        self.root_wall_limit_us = l.wall_ms.map(|v| v * 1000);
        self.root_human_wait_limit_us = l.human_wait_ms.map(|v| v * 1000);
        self.root_max_model_attempts = l.max_model_attempts;
        self.root_max_model_turns = l.max_model_turns;
        self.root_max_depth = l.max_depth;
        self.root_max_parallel = l.max_parallel;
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
                    credit: self.root_credit_limit,
                    execution_ms: Some(us / 1000),
                    wall_ms: self.root_wall_limit_us.map(|v| v / 1000),
                    human_wait_ms: self.root_human_wait_limit_us.map(|v| v / 1000),
                    max_depth: self.root_max_depth,
                    max_parallel: self.root_max_parallel,
                    max_model_attempts: self.root_max_model_attempts,
                    max_model_turns: self.root_max_model_turns,
                },
                service_limit: self.root_service_limit,
                service_input_token_rate: self.service_input_token_rate,
                service_output_token_rate: self.service_output_token_rate,
            })
    }

    /// The settings form edits these fields together. Gateway registration is separate.
    pub fn settings_version(&self) -> Result<String, StoreError> {
        use sha2::{Digest, Sha256};
        Ok(URL_SAFE_NO_PAD.encode(Sha256::digest(serde_json::to_vec(self)?)))
    }

    fn merge(&mut self, settings: UpdateApplicationRequest) {
        if let Some(budget) = settings.monthly_budget_usd {
            self.monthly_budget_usd = budget;
        }
        if let Some(version) = settings.execution_policy_version {
            self.execution_policy_version = version.map(|policy| policy.as_str().to_owned());
        }
        if let Some(limits) = settings.limits {
            if let Some(limit) = limits.workflow_credit_limit {
                self.workflow_credit_limit = limit;
            }
            self.max_active_runs = limits.max_active_runs;
            self.max_active_runs_per_tenant = limits.max_active_runs_per_tenant;
            self.max_run_mcp_servers = limits
                .max_run_mcp_servers
                .unwrap_or(self.max_run_mcp_servers);
            self.max_input_wait_ms = limits.max_input_wait_ms.unwrap_or(self.max_input_wait_ms);
            self.max_queued_runs = limits.max_queued_runs.unwrap_or(self.max_queued_runs);
            if let Some(cap) = limits.max_queued_runs_per_tenant {
                self.max_queued_runs_per_tenant = cap;
            }
            self.max_active_workflow_runs = limits
                .max_active_workflow_runs
                .unwrap_or(self.max_active_workflow_runs);
            self.weight = limits.weight.unwrap_or(self.weight);
            (self.run_quota, self.run_quota_window_seconds) = limits.run_quota.map_or(
                (None, None),
                |RunQuota {
                     runs,
                     window_seconds,
                 }| { (Some(runs), Some(window_seconds)) },
            );
        }
        if let Some(retention) = settings.retention {
            self.event_retention_days = retention.event_retention_days;
            self.run_retention_days = retention.run_retention_days;
        }
        if let Some(hours) = settings.attention_timeout_hours {
            self.attention_timeout_hours = hours;
        }
        if let Some(gateway) = settings.tool_gateway {
            (self.tool_gateway_name, self.tool_gateway_url) = gateway
                .map_or((None, None), |ToolGateway { name, url }| {
                    (Some(name), Some(url))
                });
        }
        if let Some(envelope) = settings.envelope {
            self.max_native_tools = envelope.max_native_tools.as_str().into();
            self.max_web_search = envelope.max_web_search.as_str().into();
            self.max_gateway_tool_timeout_seconds = envelope.max_gateway_tool_timeout_seconds;
            self.allow_subscription = envelope.allow_subscription;
            self.allow_approval_forwarding = envelope.allow_approval_forwarding;
            self.gateway_owns_writes = envelope.gateway_owns_writes;
            self.catalog_management = envelope.catalog_management;
            self.box_network_hosts = envelope.box_network_hosts;
            self.box_network_package_sources = envelope.box_network_package_sources;
        }
    }

    fn settings_problem(&self) -> Option<&'static str> {
        if self.event_retention_days > self.run_retention_days {
            return Some("Events cannot be kept longer than their run.");
        }
        let retention_seconds = i64::from(self.run_retention_days) * 86_400;
        if self
            .run_quota_window_seconds
            .is_some_and(|window| i64::from(window) > retention_seconds)
        {
            return Some("The quota window cannot be longer than runs are kept.");
        }
        if retention_seconds > i64::from(i32::MAX) {
            return Some("Run retention exceeds the database range.");
        }
        None
    }
}

pub async fn issue_api_key(
    pool: &PgPool,
    id: ApplicationId,
    label: &str,
) -> Result<IssueApiKey, StoreError> {
    let mut tx = pool.begin().await?;
    let result = insert_key(&mut tx, id, label).await?;
    tx.commit().await?;
    Ok(result)
}

async fn insert_key(
    tx: &mut Transaction<'_, Postgres>,
    id: ApplicationId,
    label: &str,
) -> Result<IssueApiKey, StoreError> {
    let mut bytes = [0; 32];
    SysRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| StoreError::ApplicationKeyRandomness)?;
    let secret = format!("air_{}", URL_SAFE_NO_PAD.encode(bytes));
    let hash = hash_api_key(&secret);
    let key = query_as(
        "INSERT INTO api_key (application_id, hash, label)
         SELECT id, $2, $3 FROM application WHERE id = $1
         RETURNING id, label, created_at, revoked_at",
    )
    .bind(id.0)
    .bind(&hash[..])
    .bind(label)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(match key {
        Some(api_key) => IssueApiKey::Issued(IssuedKey { api_key, secret }),
        None => IssueApiKey::ApplicationNotFound,
    })
}

pub async fn revoke_api_key(
    pool: &PgPool,
    id: ApplicationId,
    key_id: Uuid,
) -> Result<RevokeApiKey, StoreError> {
    let revoked = query_as(
        "UPDATE api_key SET revoked_at = CURRENT_TIMESTAMP
         WHERE application_id = $1 AND id = $2 AND revoked_at IS NULL
         RETURNING id, label, created_at, revoked_at",
    )
    .bind(id.0)
    .bind(key_id)
    .fetch_optional(pool)
    .await?;
    if let Some(key) = revoked {
        return Ok(RevokeApiKey::Revoked(key));
    }
    let key = query_as(
        "SELECT id, label, created_at, revoked_at FROM api_key
         WHERE application_id = $1 AND id = $2",
    )
    .bind(id.0)
    .bind(key_id)
    .fetch_optional(pool)
    .await?;
    Ok(key.map_or(RevokeApiKey::NotFound, RevokeApiKey::Revoked))
}

pub async fn set_profile_access(
    pool: &PgPool,
    id: ApplicationId,
    profile_id: &ProfileId,
    allowed: bool,
) -> Result<ProfileAccess, StoreError> {
    let mut tx = pool.begin().await?;
    lock_application_for_admission(&mut tx, id, AdmissionLock::Exclusive).await?;
    let app_exists: bool = query_scalar("SELECT EXISTS(SELECT 1 FROM application WHERE id = $1)")
        .bind(id.0)
        .fetch_one(&mut *tx)
        .await?;
    if !app_exists {
        return Ok(ProfileAccess::ApplicationNotFound);
    }
    let profile = query_scalar::<_, i32>("SELECT 1 FROM profile WHERE id = $1 FOR KEY SHARE")
        .bind(&profile_id.0)
        .fetch_optional(&mut *tx)
        .await?;
    if profile.is_none() {
        return Ok(ProfileAccess::ProfileNotFound);
    }
    let sql = if allowed {
        "INSERT INTO application_profile (application_id, profile_id)
         VALUES ($1, $2) ON CONFLICT (application_id, profile_id) DO NOTHING"
    } else {
        "DELETE FROM application_profile WHERE application_id = $1 AND profile_id = $2"
    };
    query(sql)
        .bind(id.0)
        .bind(&profile_id.0)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(ProfileAccess::Done)
}
