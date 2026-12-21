use patina_contracts::{
    ApplicationId, RunId, SessionId, WorkflowId,
    admin::{ExecutionPolicyVersion, ProviderFailureDetail},
    v1::{ContextCompaction, ContextTrimmed, FailureCode, RunFailure, RunResult},
};
use serde_json::{Value, json};
use sqlx::{FromRow, PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    box_capacity::{
        BoxCandidate, BoxDispatch, BoxHosting, Dispatch, box_lifetime_ms, needs_box,
        reserve_box_preparation,
    },
    ledger::Guard,
    session_boxes::{self, Placement},
    session_history::{Ending, HistoryTurn, PartialTurn, append_turn, committed_turn_matches},
};

pub const LEGACY: &str = ExecutionPolicyVersion::LegacyV1.as_str();
pub const NEUTRAL: &str = ExecutionPolicyVersion::HarnessV2.as_str();
pub const RESOURCES: &str = ExecutionPolicyVersion::HarnessV3.as_str();
/// Retained for work pinned before the switch.
pub const ROOT_LEDGER: &str = ExecutionPolicyVersion::RootLedgerV1.as_str();
pub const AUTHORITY: &str = ExecutionPolicyVersion::RootLedgerV2.as_str();
pub const LEDGER_POLICIES: &[&str] = &[ROOT_LEDGER, AUTHORITY];
#[must_use]
pub fn is_ledger(policy: &str) -> bool {
    LEDGER_POLICIES.contains(&policy)
}
pub const SUPPORTED_POLICIES: &[&str] = &[LEGACY, NEUTRAL, RESOURCES, ROOT_LEDGER, AUTHORITY];
pub(crate) const LEGACY_POLICIES: &[&str] = &[LEGACY, NEUTRAL, RESOURCES];

// Independent of claims. Adding a policy to dispatch must not silently enable
// legacy terminal transitions, credit settlement or workflow advancement for it.
pub(crate) const MAINTENANCE_POLICIES: &[&str] =
    &[LEGACY, NEUTRAL, RESOURCES, ROOT_LEDGER, AUTHORITY];

pub async fn planning_fleet_ready(pool: &PgPool) -> Result<bool, StoreError> {
    Ok(query_scalar("SELECT planning_fleet_ready()")
        .fetch_one(pool)
        .await?)
}

pub async fn split_fleet_ready(pool: &PgPool) -> Result<bool, StoreError> {
    Ok(query_scalar("SELECT split_fleet_ready()")
        .fetch_one(pool)
        .await?)
}

pub(crate) async fn ledger_fleet_ready(conn: &mut PgConnection) -> Result<bool, sqlx::Error> {
    query_scalar(
        "SELECT coordination_fleet_ready() AND execution_policy_fleet_ready('root-ledger-v1')
         AND EXISTS(SELECT FROM worker_registration WHERE NOT draining AND expires_at>statement_timestamp())",
    )
    .fetch_one(conn)
    .await
}

/// Describes the pinned request format independently of admission and worker
/// support. The ledger policy inherits the v3 format.
#[derive(Clone, Copy)]
pub struct PolicyCapabilities {
    pub harness_settings: bool,
    pub neutral_team_notice: bool,
    pub resource_observations: bool,
}

#[must_use]
pub fn policy_capabilities(version: &str) -> Option<PolicyCapabilities> {
    match version {
        LEGACY => Some(PolicyCapabilities {
            harness_settings: false,
            neutral_team_notice: false,
            resource_observations: false,
        }),
        NEUTRAL | RESOURCES | ROOT_LEDGER | AUTHORITY => Some(PolicyCapabilities {
            harness_settings: true,
            neutral_team_notice: true,
            resource_observations: matches!(version, RESOURCES | ROOT_LEDGER | AUTHORITY),
        }),
        _ => None,
    }
}

/// A missing block selects the pinned version's defaults. Legacy profiles
/// allowed arbitrary adapter settings, so never parse their harness key.
fn harness(
    version: &str,
    settings: &Value,
) -> Result<Option<patina_contracts::admin::HarnessSettings>, StoreError> {
    if !policy_capabilities(version).is_some_and(|policy| policy.harness_settings) {
        return Ok(None);
    }
    Ok(Some(
        settings
            .get("harness")
            .cloned()
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default(),
    ))
}

pub const ADAPTER: &str = "patina";
pub const MIN_OUTPUT_TOKENS: i32 = 16;
const NESTED_WORKFLOW_VERSION: u8 = 1;

pub struct WorkerRegistration {
    pub instance_id: Uuid,
    pub slots: i32,
    pub provider_key_id: Option<String>,
    pub subscriptions_resolved: bool,
}

#[derive(Clone, Copy)]
pub struct WorkerAdmission {
    pub slots: i32,
    pub sampled_at: chrono::DateTime<chrono::Utc>,
    pub max_age_ms: i64,
}

#[derive(Clone)]
pub struct WorkerBoxCapacity {
    pub sample: Option<patina_contracts::admin::BoxHostSample>,
    pub max_run_ms: Option<i32>,
    pub named_network: bool,
    pub available: Option<bool>,
}

impl WorkerRegistration {
    pub async fn heartbeat(&self, pool: &PgPool, ttl_ms: i32) -> Result<(), StoreError> {
        self.heartbeat_for_adapter(pool, ttl_ms, ADAPTER).await
    }

    async fn heartbeat_for_adapter(
        &self,
        pool: &PgPool,
        ttl_ms: i32,
        adapter: &str,
    ) -> Result<(), StoreError> {
        self.publish(pool, ttl_ms, adapter, None).await
    }

    pub async fn heartbeat_with_admission(
        &self,
        pool: &PgPool,
        ttl_ms: i32,
        admission: WorkerAdmission,
    ) -> Result<(), StoreError> {
        self.publish(pool, ttl_ms, ADAPTER, Some(admission)).await
    }

    async fn publish(
        &self,
        pool: &PgPool,
        ttl_ms: i32,
        adapter: &str,
        admission: Option<WorkerAdmission>,
    ) -> Result<(), StoreError> {
        let capabilities = json!({
            "executionPolicyVersions": SUPPORTED_POLICIES,
            "maintenancePolicyVersions": MAINTENANCE_POLICIES,
            "nestedWorkflowVersion": NESTED_WORKFLOW_VERSION, "catalogVersion": 1, "teamVersion":1, "splitVersion":1, "planningVersion":1,
            "executionLedgerFormats":[2], "maintenanceLedgerFormats":[2],
            "credentialResolved": self.provider_key_id.is_some(),
            "providerKeyId": self.provider_key_id,
            "subscriptionsResolved": self.subscriptions_resolved
        });
        let adapters = json!({ (adapter): capabilities });
        // Queue tests use a private adapter to isolate candidates in a shared database.
        #[cfg(test)]
        let adapters = if adapter == ADAPTER {
            adapters
        } else {
            json!({(ADAPTER):capabilities,(adapter):capabilities})
        };
        query(
            "WITH sample AS (
                 SELECT clock_timestamp() AS now, $6::timestamptz + $7::bigint * interval '1 ms' AS stale_at
             )
             INSERT INTO worker_registration
                 (instance_id, worker_id, adapters, slots, registered_at, expires_at, admission_slots,
                  admission_sampled_at, last_heartbeat_at)
             SELECT $1, $1::uuid::text, $2, $3, date_trunc('milliseconds', now),
                    LEAST(now + $4 * interval '1 ms',
                          CASE WHEN $5::int > 0 AND stale_at > now THEN stale_at END),
                    CASE WHEN stale_at <= now THEN 0 ELSE $5 END, $6, now
             FROM sample
             ON CONFLICT (instance_id) DO UPDATE SET adapters = excluded.adapters,
                 slots = excluded.slots, expires_at = excluded.expires_at,
                 admission_slots = excluded.admission_slots, admission_sampled_at = excluded.admission_sampled_at,
                 last_heartbeat_at = excluded.last_heartbeat_at",
        )
        .bind(self.instance_id)
        .bind(adapters)
        .bind(self.slots)
        .bind(ttl_ms)
        .bind(admission.map(|sample| sample.slots))
        .bind(admission.map(|sample| sample.sampled_at))
        .bind(admission.map(|sample| sample.max_age_ms))
        .execute(pool)
        .await?;
        Ok(())
    }

    pub async fn publish_box_capacity(
        &self,
        pool: &PgPool,
        capacity: WorkerBoxCapacity,
        max_age_ms: i32,
    ) -> Result<(), StoreError> {
        query(
            "UPDATE worker_registration SET box_max_run_ms = $2, box_named_network = $3,
                 box_host_sample = COALESCE($6::jsonb,box_host_sample),
                 box_host_sampled_at = CASE WHEN $6 IS NULL THEN box_host_sampled_at ELSE statement_timestamp() END,
                 box_capacity_available = $4,
                 box_capacity_sampled_at = CASE WHEN $4::bool IS NOT NULL THEN statement_timestamp() END,
                 box_capacity_expires_at = CASE WHEN $4::bool IS NOT NULL
                     THEN statement_timestamp() + $5 * interval '1 ms' END
             WHERE instance_id = $1",
        )
        .bind(self.instance_id)
        .bind(capacity.max_run_ms)
        .bind(capacity.named_network)
        .bind(capacity.available)
        .bind(max_age_ms)
        .bind(capacity.sample.map(sqlx::types::Json))
        .execute(pool)
        .await?;
        Ok(())
    }

    pub async fn drain(&self, pool: &PgPool) -> Result<(), StoreError> {
        query("UPDATE worker_registration SET draining = true WHERE instance_id = $1")
            .bind(self.instance_id)
            .execute(pool)
            .await?;
        Ok(())
    }

    pub async fn expire(&self, pool: &PgPool) -> Result<(), StoreError> {
        // Both columns are timestamp(3). Rounding up can keep an expired worker
        // live for the next fleet check. Older writers may have rounded registration up.
        query(
            "UPDATE worker_registration
             SET expires_at = greatest(registered_at, date_trunc('milliseconds', statement_timestamp()))
             WHERE instance_id = $1",
        )
        .bind(self.instance_id)
        .execute(pool)
        .await?;
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub struct RunFence {
    pub application_id: ApplicationId,
    pub run_id: RunId,
    pub fence: i32,
}

#[derive(FromRow)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Each flag maps to an independent column in the dispatch query."
)]
pub(crate) struct QueuedRun {
    execution_policy_version: String,
    pub(crate) workflow_id: Option<Uuid>,
    reasoning_effort: Option<String>,
    web_search_off: Option<bool>,
    gateway_requested: bool,
    external_servers: i16,
    application_id: Uuid,
    id: Uuid,
    fence: i32,
    needs_box: bool,
    box_enabled: bool,
    execution_policy: Option<Value>,
    max_native_tools: String,
    max_web_search: String,
    #[sqlx(skip)]
    network_hosts: Vec<String>,
    pub(crate) session_id: Uuid,
    input: Value,
    context: Option<String>,
    instructions: Option<Value>,
    output_schema: Option<Value>,
    deadline_ms: Option<i32>,
    max_output_tokens: i32,
    model: Option<String>,
    pub(crate) settings: Value,
    credential_ref: Option<String>,
    retry_provider: bool,
    image_input: Option<bool>,
    profile_id: Option<String>,
    profile_revision: Option<i32>,
    agent_identity: Option<Value>,
    child_agents: Option<sqlx::types::Json<Vec<patina_contracts::v1::ChildAgent>>>,
    split_owner_node_id: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimAccess {
    Execute,
    /// Deliver the sealed child result after revocation without starting new work.
    DeliverWorkflowResult,
}

#[derive(FromRow)]
pub struct PlanningOwner {
    pub tenant_id: String,
    pub actor_id: String,
    pub snapshot_id: Option<Uuid>,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent claim attributes include tool grants, provider capabilities and recovery state"
)]
pub struct ClaimedRun {
    pub reporting: bool,
    pub planning: Option<Box<PlanningOwner>>,
    pub child_agents: Vec<patina_contracts::v1::ChildAgent>,
    pub split_owner_node_id: Option<Uuid>,
    pub harness: Option<patina_contracts::admin::HarnessSettings>,
    pub execution_policy_version: String,
    pub team_root_id: Option<RunId>,
    pub workflow_id: Option<WorkflowId>,
    pub reasoning_effort: Option<String>,
    pub gateway_requested: bool,
    /// How many external MCP servers the run selected at acceptance.
    pub external_servers: i16,
    pub fence: RunFence,
    pub session_id: SessionId,
    pub input: Value,
    pub context: Option<String>,
    pub instructions: Option<Value>,
    pub output_schema: Option<Value>,
    /// What is left of the run's execution budget, which its first claim started.
    pub deadline_ms: Option<i32>,
    pub effective_deadline: Option<chrono::DateTime<chrono::Utc>>,
    /// The run parked on an MCP task and continues its saved turn.
    pub resumed: bool,
    pub access: ClaimAccess,
    pub max_output_tokens: i32,
    pub model: Option<String>,
    pub settings: Value,
    pub effective_sandbox: patina_contracts::admin::SandboxMode,
    pub box_tools: BoxToolAccess,
    pub web_search: EffectiveWebSearch,
    pub credential_ref: Option<String>,
    pub image_input: bool,
}

impl ClaimedRun {
    #[must_use]
    pub fn uses_children(&self) -> bool {
        self.split_owner_node_id.is_some() || !self.child_agents.is_empty()
    }

    #[must_use]
    pub fn is_standalone(&self) -> bool {
        self.workflow_id.is_none() && self.team_root_id.is_none()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoxToolAccess {
    None,
    Full,
}

impl BoxToolAccess {
    #[must_use]
    pub fn enabled(self) -> bool {
        self == Self::Full
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectiveSearchMode {
    Cached,
    Live,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EffectiveWebSearch {
    Off,
    Enabled {
        mode: EffectiveSearchMode,
        domains: Vec<String>,
    },
}

#[derive(FromRow)]
pub struct SealedProviderKey {
    pub provider: String,
    pub sealed_secret: Vec<u8>,
    pub key_id: String,
}

pub async fn find_provider_key(
    pool: &PgPool,
    run: RunFence,
    name: &str,
) -> Result<Option<SealedProviderKey>, StoreError> {
    Ok(query_as(
        "SELECT key.provider, key.sealed_secret, key.key_id FROM run r
         JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
         JOIN provider_key key ON p.credential_ref = 'apikey:' || key.name
         JOIN attempt a ON a.run_id = r.id AND a.fence = r.fence AND a.provider_key_id = key.id
         WHERE r.application_id = $1 AND r.id = $2 AND r.fence = $3
           AND r.status = 'running' AND r.lease_expires_at > clock_timestamp()
           AND key.name = $4 AND key.revoked_at IS NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(name)
    .fetch_optional(pool)
    .await?)
}

macro_rules! eligible_profile {
    () => { eligible_profile!(plain_agent_run!()) };
    ($owned:expr) => {
        concat!(
            " JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
              LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
              WHERE (p.adapter = $1 OR (s.gateway_target IS NOT NULL AND $1='patina')) AND ($2::uuid IS NULL OR r.application_id = $2) AND ",
            $owned
        )
    };
}

macro_rules! plain_agent_run {
    () => { $crate::execution::plain_agent_run!(" AND (r.gateway_version IS NULL OR r.gateway_fenced_token IS NOT NULL)") };
    // A rotated grant prevents another claim, but cannot relinquish recovery ownership.
    ($grant:literal) => {
        concat!(" ((p.adapter_kind = 'agent' OR s.gateway_target IS NOT NULL)
            AND r.workflow_id IS NOT DISTINCT FROM s.workflow_id
            AND (r.workflow_id IS NULL OR EXISTS (
                SELECT FROM workflow w WHERE (w.application_id, w.id) = (r.application_id, r.workflow_id)
                  AND w.rust_owned))", $grant, ") ")
    };
}

pub(crate) use plain_agent_run;

macro_rules! queue_timeout_ms {
    ($default:literal) => {
        concat!(
            "COALESCE((p.settings->>'queueTimeoutMs')::bigint, ",
            $default,
            ")"
        )
    };
}

macro_rules! background_run {
    () => {
        "(coalesce(p.settings,'{}') @> '{\"background\":true}'::jsonb)"
    };
}

macro_rules! eligible_claim {
    ($parent_lock:literal) => {
        concat!(
            " AND (r.status = 'queued' OR (r.status = 'waiting_mcp_task' AND r.box_wait_tool_call_id IS NOT NULL AND EXISTS (SELECT FROM outbox d WHERE d.run_id=r.id AND d.topic='run.dispatch'))) AND r.cancel_requested_at IS NULL
         AND team_can_dispatch(r.application_id,r.id)
         AND (r.step_sequence > 0 OR r.execution_deadline_at IS NOT NULL OR r.created_at > statement_timestamp() - ",
            queue_timeout_ms!("$4"),
            " * interval '1 ms')
         AND (r.execution_deadline_at IS NULL OR r.execution_deadline_at > statement_timestamp())
         AND (r.workflow_id IS NULL OR EXISTS (
             SELECT FROM workflow w WHERE (w.application_id, w.id) = (r.application_id, r.workflow_id)
               AND w.rust_owned AND w.status = 'running' AND w.cancel_requested_at IS NULL AND NOT workflow_cancel_pending(w.application_id,w.id)
               AND workflow_deadline(w.deadline_at,w.paused_budget) > statement_timestamp() ",
            $parent_lock,
            ")) "
        )
    };
}

macro_rules! worker_compatible {
    ($credential:literal, $key_id:literal, $subscriptions:literal) => {
        concat!(
            " (",
            $credential,
            " IS NULL OR ",
            $credential,
            " NOT LIKE 'apikey:%'
                OR (",
            $key_id,
            " IS NOT NULL
                    -- During key rotation, leave sealed keys to workers that can open them.
                    -- Missing or revoked keys are still claimed and fail.
                    AND NOT EXISTS (SELECT FROM provider_key k
                                    WHERE k.name = substr(",
            $credential,
            ", 8) AND k.revoked_at IS NULL
                                      AND k.key_id IS NOT NULL AND k.key_id <> ",
            $key_id,
            ")))
              AND (",
            $subscriptions,
            " OR ",
            $credential,
            " IS NULL
                   OR (",
            $credential,
            " NOT LIKE 'chatgpt:%'
                       AND ",
            $credential,
            " NOT LIKE 'antigravity:%'
                       AND ",
            $credential,
            " NOT LIKE 'claude:%'))"
        )
    };
}

pub(crate) use worker_compatible;

mod fair_dispatch;

pub(crate) use fair_dispatch::mapped_provider_scopes;
use fair_dispatch::{DispatchScope, next_fair_run};

pub async fn claim_run(
    pool: &PgPool,
    worker: &WorkerRegistration,
    application: Option<ApplicationId>,
    lease_ms: i32,
    max_queue_ms: i32,
) -> Result<Option<ClaimedRun>, StoreError> {
    claim_scoped_run(
        pool,
        worker,
        DispatchScope {
            adapter: ADAPTER,
            application,
        },
        lease_ms,
        max_queue_ms,
    )
    .await
}

async fn claim_scoped_run(
    pool: &PgPool,
    worker: &WorkerRegistration,
    scope: DispatchScope<'_>,
    lease_ms: i32,
    max_queue_ms: i32,
) -> Result<Option<ClaimedRun>, StoreError> {
    match dispatch_scoped_run(
        pool,
        worker,
        scope,
        lease_ms,
        max_queue_ms,
        BoxDispatch::Unavailable,
    )
    .await?
    {
        Dispatch::Claimed(run) => Ok(Some(*run)),
        Dispatch::Idle | Dispatch::PrepareBox(_) => Ok(None),
    }
}

pub async fn dispatch_run(
    pool: &PgPool,
    worker: &WorkerRegistration,
    application: Option<ApplicationId>,
    lease_ms: i32,
    max_queue_ms: i32,
    box_hosting: Option<BoxHosting>,
) -> Result<Dispatch, StoreError> {
    dispatch_run_with_session_host(
        pool,
        worker,
        application,
        lease_ms,
        max_queue_ms,
        box_hosting,
        None,
    )
    .await
}

pub async fn dispatch_run_with_session_host(
    pool: &PgPool,
    worker: &WorkerRegistration,
    application: Option<ApplicationId>,
    lease_ms: i32,
    max_queue_ms: i32,
    box_hosting: Option<BoxHosting>,
    host: Option<crate::session_boxes::SessionBoxHost>,
) -> Result<Dispatch, StoreError> {
    dispatch_scoped_run(
        pool,
        worker,
        DispatchScope {
            adapter: ADAPTER,
            application,
        },
        lease_ms,
        max_queue_ms,
        match (box_hosting, host) {
            (Some(hosting), Some(host)) => BoxDispatch::AvailableWithSession(hosting, host),
            (Some(hosting), None) => BoxDispatch::Available(hosting),
            (None, _) => BoxDispatch::Unavailable,
        },
    )
    .await
}

pub async fn claim_with_ready_box(
    pool: &PgPool,
    worker: &WorkerRegistration,
    application: Option<ApplicationId>,
    lease_ms: i32,
    max_queue_ms: i32,
    candidate: BoxCandidate,
) -> Result<Option<ClaimedRun>, StoreError> {
    match dispatch_scoped_run(
        pool,
        worker,
        DispatchScope {
            adapter: ADAPTER,
            application,
        },
        lease_ms,
        max_queue_ms,
        BoxDispatch::Ready(candidate),
    )
    .await?
    {
        Dispatch::Claimed(run) => Ok(Some(*run)),
        Dispatch::Idle | Dispatch::PrepareBox(_) => Ok(None),
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "Claim and attempt creation share one transaction"
)]
async fn dispatch_scoped_run(
    pool: &PgPool,
    worker: &WorkerRegistration,
    scope: DispatchScope<'_>,
    lease_ms: i32,
    max_queue_ms: i32,
    boxes: BoxDispatch,
) -> Result<Dispatch, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
        .await?;
    query("SELECT set_config('patina.long_run_control','on',true),set_config('patina.limit_waits','on',true)")
        .execute(&mut *tx)
        .await?;
    let preparation_id = boxes.ready().map(|candidate| candidate.preparation_id);
    let Some((mut row, admission, ledger)) =
        next_fair_run(&mut tx, scope, worker, max_queue_ms, &boxes).await?
    else {
        tx.commit().await?;
        return Ok(Dispatch::Idle);
    };
    let Some(access) = claim_access(&mut tx, &row).await? else {
        fail_unclaimable(&mut tx, &row, REVOKED_PROFILE).await?;
        if let Some(guard) = ledger {
            guard.retire(&mut tx).await?;
        }
        tx.commit().await?;
        return Ok(Dispatch::Idle);
    };
    let Ok(harness) = harness(&row.execution_policy_version, &row.settings) else {
        let message = format!(
            "The profile's harness settings are not valid for {}.",
            row.execution_policy_version
        );
        fail_unclaimable(&mut tx, &row, &message).await?;
        if let Some(guard) = ledger {
            guard.retire(&mut tx).await?;
        }
        tx.commit().await?;
        return Ok(Dispatch::Idle);
    };
    if row.needs_box && preparation_id.is_none() {
        let Some(fence) = row.fence.checked_add(1) else {
            return Ok(Dispatch::Idle);
        };
        let identity = RunFence {
            application_id: ApplicationId(row.application_id),
            run_id: RunId(row.id),
            fence,
        };
        let execution_deadline_at = query_scalar(
            "SELECT execution_deadline_at FROM run WHERE (application_id, id) = ($1, $2)",
        )
        .bind(identity.application_id.0)
        .bind(identity.run_id.0)
        .fetch_one(&mut *tx)
        .await?;
        let preparation_id = reserve_box_preparation(&mut tx, identity).await?;
        let session_box = match session_boxes::reserve(
            &mut tx,
            &row,
            identity,
            preparation_id,
            boxes.session_host(),
        )
        .await?
        {
            Placement::Wait => return Ok(Dispatch::Idle),
            Placement::Fresh => None,
            Placement::Persistent(reservation) => Some(Box::new(reservation)),
        };
        if let Some(guard) = &ledger
            && !guard.prepare(&mut tx, identity).await?
        {
            return Ok(Dispatch::Idle);
        }
        tx.commit().await?;
        return Ok(Dispatch::PrepareBox(BoxCandidate {
            identity,
            preparation_id,
            deadline_ms: row.deadline_ms,
            execution_deadline_at,
            network_hosts: row.network_hosts,
            session_box,
        }));
    }
    // Keep the queued-to-running transition (and its long-run control trigger)
    // inside the locked ready claim. A failed claim rolls this back too.
    if let Some(id) = preparation_id {
        query(
            "UPDATE run SET status='queued' WHERE (application_id,id,fence)=($1,$2,$3)
               AND status='waiting_mcp_task' AND box_wait_tool_call_id IS NOT NULL
               AND box_preparation_id=$4 AND box_preparation_expires_at>clock_timestamp()",
        )
        .bind(row.application_id)
        .bind(row.id)
        .bind(row.fence)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    }
    let claimed: Option<(i32, Option<i32>, bool, Option<Uuid>)> = query_as(concat!(
        "WITH claimed AS (
             UPDATE run SET status = 'running', fence = fence + 1, lease_owner = $3::uuid::text,
                 durable_fence = fence + 1,
                 long_run_control = true,
                 step_sequence = step_sequence + 1,
                 lease_expires_at = clock_timestamp() + $4 * interval '1 ms',
                 last_event_seq = last_event_seq + 1, updated_at = clock_timestamp(),
                  gateway_claim_binding = CASE WHEN gateway_version = 1 THEN
                      (SELECT jsonb_build_object('name', a.tool_gateway_name, 'url', a.tool_gateway_url)
                       FROM application a WHERE a.id = run.application_id
                       AND a.gateway_registration_generation = run.gateway_registration_generation)
                  END,
                  box_eligible = COALESCE(box_eligible,$8),
                  box_session_requests = box_session_requests + $9::bool::int,
                  box_session_restarts = box_session_restarts + $10::bool::int,
                  box_attached_fence = CASE WHEN $7::uuid IS NOT NULL THEN fence + 1 END,
                  box_opened_at = COALESCE(box_opened_at, CASE WHEN $7::uuid IS NOT NULL THEN clock_timestamp() END),
                  box_preparation_id = NULL, box_preparation_expires_at = NULL,
                  execution_deadline_at = COALESCE(execution_deadline_at, LEAST(
                      clock_timestamp() + deadline_ms * interval '1 ms',
                      (SELECT workflow_deadline(j.deadline_at,j.paused_budget) FROM team_job j JOIN team_turn x
                       ON (x.application_id,x.root_id)=(j.application_id,j.id) WHERE (x.application_id,x.run_id)=(run.application_id,run.id)),
                      (SELECT workflow_deadline(w.deadline_at,w.paused_budget) FROM workflow w
                       WHERE (w.application_id, w.id) = (run.application_id, run.workflow_id) AND w.rust_owned)))
             WHERE application_id = $1 AND id = $2 AND status = 'queued' AND cancel_requested_at IS NULL
               AND (step_sequence > 0 OR execution_deadline_at IS NOT NULL OR created_at > clock_timestamp() - (
                   SELECT ", queue_timeout_ms!("$6"), " FROM session s
                   LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
                   WHERE (s.application_id, s.id) = (run.application_id, run.session_id)) * interval '1 ms')
               AND (execution_deadline_at IS NULL OR execution_deadline_at > clock_timestamp())
               AND (workflow_id IS NULL OR EXISTS (
                   SELECT FROM workflow w WHERE (w.application_id, w.id) = (run.application_id, run.workflow_id)
                     AND w.rust_owned AND w.status = 'running' AND w.cancel_requested_at IS NULL AND NOT workflow_cancel_pending(w.application_id,w.id)
                     AND workflow_deadline(w.deadline_at,w.paused_budget) > clock_timestamp()))
               AND ($7::uuid IS NULL OR (box_preparation_id = $7 AND box_preparation_expires_at > clock_timestamp()
                    AND (NOT $9::bool OR EXISTS (
                        SELECT FROM session_box b WHERE (b.application_id,b.run_id,b.preparation_id)=(run.application_id,run.id,$7)
                          AND b.state='active' AND NOT b.retire_on_stop AND b.active_until>clock_timestamp()))))
             RETURNING application_id, id AS run_id, fence, last_event_seq, step_sequence,
                 CASE WHEN execution_deadline_at IS NOT NULL THEN
                     GREATEST(1, ceil(extract(epoch FROM execution_deadline_at - clock_timestamp()) * 1000))::int END
                     AS remaining_ms,
                 (run.step_sequence > 1 OR recovery_count > 0
                  OR EXISTS (SELECT FROM run_agent_checkpoint c
                         WHERE (c.application_id, c.run_id) = (run.application_id, run.id))
                  OR EXISTS (SELECT FROM run_mcp_task t
                         WHERE (t.application_id, t.run_id) = (run.application_id, run.id)
                           AND t.phase = 'ready')) AS resumed,
                 (SELECT x.root_id FROM team_turn x
                  WHERE (x.application_id,x.run_id)=(run.application_id,run.id)) AS team_root_id
         ), resumed_turn AS (
             DELETE FROM run_partial_turn p USING claimed c
             WHERE c.resumed AND (p.application_id,p.run_id)=(c.application_id,c.run_id)
         ), checkpoint AS (
             INSERT INTO run_step (application_id, run_id, sequence, fence, kind, payload)
             SELECT application_id, run_id, step_sequence, fence, 'started', 'null'::jsonb
             FROM claimed
         ), started AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, run_id, last_event_seq,
                    CASE WHEN resumed THEN 'status.changed' ELSE 'run.started' END,
                    CASE WHEN resumed THEN '{\"status\":\"running\"}'::jsonb ELSE $5 END
             FROM claimed
         ), consumed AS (
             DELETE FROM outbox o USING claimed c WHERE o.run_id = c.run_id AND o.topic = 'run.dispatch'
         )
         SELECT fence, remaining_ms, resumed, team_root_id FROM claimed"
    ))
    .bind(row.application_id)
    .bind(row.id)
    .bind(worker.instance_id)
    .bind(lease_ms)
    .bind({
        let mut event = json!({});
        if let Some(id) = row.profile_id {
            event = json!({"profileId":id,"profileRevision":row.profile_revision});
        }
        if let Some(agent) = row.agent_identity {
            event["agent"] = agent;
        }
        event
    })
    .bind(max_queue_ms)
    .bind(preparation_id)
    .bind(row.box_enabled)
    .bind(boxes.ready().is_some_and(|c| c.session_box.is_some()))
    .bind(boxes.ready().and_then(|c| c.session_box.as_ref()).is_some_and(|s|s.restarted))
    .fetch_optional(&mut *tx)
    .await?;
    let Some((fence, remaining_ms, resumed, team_root_id)) = claimed else {
        return Ok(Dispatch::Idle);
    };
    let fence = RunFence {
        application_id: ApplicationId(row.application_id),
        run_id: RunId(row.id),
        fence,
    };
    // The attempt trigger must see the new fence before it binds the credit hold.
    query(
        "INSERT INTO attempt (run_id, fence, worker_id, provider_key_id, subscription_account_id)
           VALUES ($1, $2, $3::uuid::text, $4, $5)",
    )
    .bind(fence.run_id.0)
    .bind(fence.fence)
    .bind(worker.instance_id)
    .bind(admission.credential.provider_key_id)
    .bind(admission.credential.subscription_account_id)
    .execute(&mut *tx)
    .await?;
    if !resumed && (harness.is_some() || (row.workflow_id.is_none() && team_root_id.is_none())) {
        crate::run_anomalies::start(
            &mut tx,
            fence,
            crate::profiles::effective_model(&row.settings, row.model.as_deref()),
            harness.as_ref().and_then(|h| h.anomalies),
        )
        .await?;
    }
    admission.acquire(&mut tx, fence).await?;
    query(
        "UPDATE run SET lease_expires_at = clock_timestamp() + $4 * interval '1 ms'
         WHERE application_id = $1 AND id = $2 AND fence = $3",
    )
    .bind(fence.application_id.0)
    .bind(fence.run_id.0)
    .bind(fence.fence)
    .bind(lease_ms)
    .execute(&mut *tx)
    .await?;
    let planning = if ledger.as_ref().is_some_and(Guard::owns_plan) {
        Some(Box::new(
            query_as::<_, PlanningOwner>(
                "SELECT s.tenant_id,s.actor_id,r.snapshot_id FROM run r JOIN session s
             ON (s.application_id,s.id)=(r.application_id,r.session_id)
             WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)",
            )
            .bind(fence.application_id.0)
            .bind(fence.run_id.0)
            .bind(fence.fence)
            .fetch_one(&mut *tx)
            .await?,
        ))
    } else {
        None
    };
    let child_agents = if ledger
        .as_ref()
        .is_some_and(|g| g.permits_tool(patina_tools::children::NAME, false))
    {
        row.child_agents.map(|j| j.0).unwrap_or_default()
    } else {
        Vec::new()
    };
    let delegate = ledger
        .as_ref()
        .is_some_and(|g| g.shared() && g.permits_tool(patina_tools::delegate::NAME, false));
    // Policies predating authority bindings permit reporting implicitly.
    let reporting = ledger
        .as_ref()
        .is_none_or(|g| g.permits_tool(patina_tools::problem::NAME, false));
    let authority = ledger.as_ref().and_then(Guard::authority).cloned();
    let effective = if let Some(guard) = ledger {
        let Some(deadline) = guard
            .claimed(&mut tx, fence, preparation_id.is_some())
            .await?
        else {
            return Ok(Dispatch::Idle);
        };
        Some(deadline)
    } else {
        None
    };
    tx.commit().await?;
    let mut box_tools = crate::policy::box_tool_access(
        row.box_enabled,
        row.execution_policy.as_ref(),
        &row.max_native_tools,
    );
    let mut web_search = if row.web_search_off == Some(true) {
        EffectiveWebSearch::Off
    } else {
        crate::policy::effective_web_search(
            &row.settings,
            row.execution_policy.as_ref(),
            &row.max_web_search,
        )
    };
    if let Some(binding) = authority {
        use patina_runtime::authority::{Native, Right, Search};
        let p = binding.permissions;
        row.model = Some(binding.model);
        row.settings["askUser"] = json!(p.rights.contains(&Right::Ask));
        row.settings["delegate"] = json!(delegate);
        row.box_enabled &= p.rights.contains(&Right::Sandbox);
        if !row.box_enabled || !p.rights.contains(&Right::Workspace) || p.native != Native::Full {
            box_tools = BoxToolAccess::None;
        }
        if !row.box_enabled {
            row.settings["sandboxMode"] = json!("off");
        }
        if let EffectiveWebSearch::Enabled { mode, domains } = &mut web_search {
            if p.search == Search::Cached {
                *mode = EffectiveSearchMode::Cached;
            }
            if let Some(allowed) = &p.domains {
                if domains.is_empty() {
                    domains.extend(allowed.iter().cloned());
                } else {
                    domains.retain(|d| allowed.contains(d));
                }
            }
            if p.search == Search::Off || (p.domains.is_some() && domains.is_empty()) {
                web_search = EffectiveWebSearch::Off;
            }
        }
    }
    Ok(Dispatch::Claimed(Box::new(ClaimedRun {
        reporting,
        planning,
        child_agents,
        split_owner_node_id: row.split_owner_node_id,
        harness,
        execution_policy_version: row.execution_policy_version,
        team_root_id: team_root_id.map(RunId),
        workflow_id: row.workflow_id.map(WorkflowId),
        gateway_requested: row.gateway_requested,
        external_servers: row.external_servers,
        fence,
        session_id: SessionId(row.session_id),
        input: row.input,
        context: row.context,
        reasoning_effort: row.reasoning_effort,
        instructions: row.instructions,
        output_schema: row.output_schema,
        deadline_ms: effective
            .map(|d| i32::try_from(d.remaining_ms).unwrap_or(i32::MAX))
            .or(remaining_ms),
        effective_deadline: effective.map(|d| d.at),
        resumed,
        access,
        max_output_tokens: row.max_output_tokens,
        model: row.model,
        effective_sandbox: if row.box_enabled {
            patina_contracts::admin::SandboxMode::from_settings(&row.settings)
        } else {
            patina_contracts::admin::SandboxMode::Off
        },
        box_tools,
        web_search,
        settings: row.settings,
        credential_ref: row.credential_ref,
        image_input: row.image_input.unwrap_or(false),
    })))
}

#[derive(Debug, PartialEq, Eq)]
pub enum LeaseState {
    Active,
    CancelRequested,
    FenceLost,
}

impl From<Option<bool>> for LeaseState {
    fn from(value: Option<bool>) -> Self {
        match value {
            Some(false) => Self::Active,
            Some(true) => Self::CancelRequested,
            None => Self::FenceLost,
        }
    }
}

pub async fn renew_lease(
    pool: &PgPool,
    run: RunFence,
    lease_ms: i32,
) -> Result<LeaseState, StoreError> {
    let mut tx = pool.begin().await?;
    let ledger = Guard::for_fence(&mut tx, run).await?;
    lock_run_fence(&mut tx, run).await?;
    let cancelled: Option<bool> = query_scalar(
        "UPDATE run SET lease_expires_at = clock_timestamp() + $4 * interval '1 ms'
         WHERE application_id = $1 AND id = $2 AND fence = $3
           AND status = 'running' AND lease_expires_at > clock_timestamp()
           AND (cancel_requested_at IS NOT NULL OR box_attached_fence IS DISTINCT FROM fence OR NOT EXISTS (
               SELECT FROM session_box b WHERE (b.application_id,b.run_id)=(run.application_id,run.id)
                   AND b.state='active' AND b.retire_on_stop))
         RETURNING cancel_requested_at IS NOT NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(lease_ms)
    .fetch_optional(&mut *tx)
    .await?;
    if cancelled.is_some()
        && let Some(guard) = ledger
        && !guard.renew(&mut tx, run).await?
    {
        return Ok(LeaseState::CancelRequested);
    }
    tx.commit().await?;
    Ok(cancelled.into())
}

/// Makes the current claim eligible for the same recovery path as an expired lease.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn release_for_recovery(pool: &PgPool, run: RunFence) -> Result<LeaseState, StoreError> {
    let mut tx = pool.begin().await?;
    crate::ledger::Guard::for_fence(&mut tx, run).await?;
    let cancelled: Option<bool> = query_scalar(
        "UPDATE run SET lease_expires_at = clock_timestamp(), graceful_release = true
         WHERE (application_id, id, fence) = ($1, $2, $3)
           AND status = 'running'
           AND lease_expires_at > clock_timestamp()
         RETURNING cancel_requested_at IS NOT NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(cancelled.into())
}

pub async fn run_has_cancel_request(pool: &PgPool, run: RunFence) -> Result<bool, StoreError> {
    Ok(query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM run
            WHERE application_id = $1 AND id = $2 AND fence = $3
              AND status = 'running' AND lease_expires_at > clock_timestamp()
              AND cancel_requested_at IS NOT NULL
        )",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_one(pool)
    .await?)
}

async fn claim_access(
    tx: &mut PgConnection,
    row: &QueuedRun,
) -> Result<Option<ClaimAccess>, StoreError> {
    // Model-free gateway sessions have no profile.
    if row.profile_id.is_none() {
        return Ok(Some(ClaimAccess::Execute));
    }
    let run = RunFence {
        application_id: ApplicationId(row.application_id),
        run_id: RunId(row.id),
        fence: row.fence,
    };
    if profile_granted(tx, run).await? == Some(true) {
        return Ok(Some(ClaimAccess::Execute));
    }
    let ready = query_scalar::<_,bool>(
        "SELECT EXISTS(SELECT FROM workflow_call c JOIN run r
         ON (r.application_id,r.id,r.wait_generation)=(c.application_id,c.parent_run_id,c.wait_generation)
         WHERE c.application_id=$1 AND c.parent_run_id=$2 AND c.state='ready')",
    )
    .bind(row.application_id)
    .bind(row.id)
    .fetch_one(tx)
    .await?;
    Ok(ready.then_some(ClaimAccess::DeliverWorkflowResult))
}

// Hold the live grant against concurrent DELETE until the claim or model
// authorization commits. No matching run means the caller lost its fence.
pub(crate) async fn profile_granted(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Option<bool>, StoreError> {
    Ok(query_scalar(
        "SELECT EXISTS(
            SELECT FROM application_profile p
            WHERE (p.application_id,p.profile_id)=(s.application_id,s.profile_id)
            FOR KEY SHARE)
         FROM run r JOIN session s ON (r.application_id,r.session_id)=(s.application_id,s.id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(tx)
    .await?)
}

macro_rules! unresolved_write {
    () => {
        "(r.step_mutation_pending OR r.gateway_write_in_flight IS NOT NULL
          OR r.box_mutation_in_flight IS NOT NULL OR EXISTS (
             SELECT FROM gateway_operation o WHERE (o.application_id,o.run_id)=(r.application_id,r.id)
               AND (o.state='task_pending' OR (o.state='sent' AND o.effect='write'
                    AND (EXISTS (SELECT FROM execution_split_child x WHERE
                      (x.application_id,x.root_id,x.child_node_id)=(r.application_id,r.execution_root_id,r.id))
                      OR EXISTS (SELECT FROM execution_root e WHERE
                        (e.application_id,e.id)=(r.application_id,r.execution_root_id)
                        AND (e.requires_nested_workflow OR (e.requires_planning AND plan_covers_run(e.application_id,e.id,r.id)))))))))"
    };
}

macro_rules! unsafe_recovery {
    () => {
        concat!(
            "(", unresolved_write!(), " OR (r.workflow_id IS NOT NULL AND workflow_step_has_write(
                r.application_id,r.execution_root_id,r.workflow_id,r.workflow_step_ordinal,r.workflow_step_attempt))
              OR (r.workflow_id IS NULL AND EXISTS (
                    SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
                      AND e.requires_planning AND plan_covers_run(e.application_id,e.id,r.id))
                  AND run_subtree_has_write(r.application_id,r.execution_root_id,r.id))
              OR (r.workflow_id IS NULL AND EXISTS (
                    SELECT FROM execution_root e JOIN workflow_call c
                      ON (c.application_id,c.execution_root_id)=(e.application_id,e.id)
                    WHERE (e.application_id,e.id,c.parent_run_id)=(r.application_id,r.execution_root_id,r.id)
                      AND e.requires_nested_workflow AND e.kind='team_job' AND c.child_workflow_id IS NOT NULL)
                  AND run_subtree_has_write(r.application_id,r.execution_root_id,r.id)))"
        )
    };
}

const REVOKED_PROFILE: &str = "The application no longer has access to this profile.";

async fn fail_unclaimable(
    tx: &mut PgConnection,
    row: &QueuedRun,
    message: &str,
) -> Result<(), StoreError> {
    query(concat!("WITH pending AS MATERIALIZED (
            SELECT parked_tool_call($1,$2) AS call, ",unsafe_recovery!()," AS unresolved
            FROM run r WHERE (r.application_id,r.id)=($1,$2)),
        failed AS (UPDATE run SET
            status=CASE WHEN unresolved THEN 'needs_attention' ELSE 'failed' END::run_status,
            attention=CASE WHEN unresolved THEN 'recovery_unsupported' END,
            attention_at=CASE WHEN unresolved THEN clock_timestamp() END,
            failure_code=CASE WHEN NOT unresolved THEN 'unsupported_capability' END,
            failure_message=CASE WHEN NOT unresolved THEN $3 END,
            updated_at=clock_timestamp(),finished_at=CASE WHEN NOT unresolved THEN clock_timestamp() END,
            box_preparation_id=NULL,box_preparation_expires_at=NULL,
            last_event_seq=last_event_seq+1+(pending.call IS NOT NULL)::int
            FROM pending WHERE (application_id,id)=($1,$2) AND status IN ('queued','waiting_mcp_task')
            RETURNING id,last_event_seq,failure_code,failure_message,pending.call,pending.unresolved),
        consumed AS (DELETE FROM outbox o USING failed f WHERE o.run_id=f.id AND o.topic='run.dispatch'),
        closed AS (INSERT INTO run_event(application_id,run_id,seq,type,payload)
            SELECT $1,$2,last_event_seq-1,'tool.completed',jsonb_build_object('toolCallId',call,
                'outcome',CASE WHEN unresolved THEN 'uncertain' ELSE 'failed' END)
            FROM failed WHERE call IS NOT NULL)
        INSERT INTO run_event(application_id,run_id,seq,type,payload)
            SELECT $1,$2,last_event_seq,CASE WHEN unresolved THEN 'status.changed' ELSE 'run.failed' END,
                CASE WHEN unresolved THEN jsonb_build_object('status','needs_attention')
                ELSE jsonb_build_object('failure',jsonb_build_object('code',failure_code,'message',failure_message)) END FROM failed"))
        .bind(row.application_id).bind(row.id).bind(message).execute(tx).await?;
    Ok(())
}

// Serialize final dispatch with SDK cancellation (workflow row) and parent
// cancellation (call row), before locking the step run. Never lock the parent.
pub(crate) async fn workflow_dispatch_allowed(
    conn: &mut PgConnection,
    run: RunFence,
) -> Result<bool, StoreError> {
    let workflow = sqlx::query_scalar::<_,Uuid>(
        "SELECT workflow_id FROM run WHERE (application_id,id,fence)=($1,$2,$3) AND workflow_id IS NOT NULL",
    ).bind(run.application_id.0).bind(run.run_id.0).bind(run.fence)
        .fetch_optional(&mut *conn).await?;
    let Some(id) = workflow else {
        return Ok(true);
    };
    let live = sqlx::query_scalar::<_, bool>(
        "SELECT status='running' AND cancel_requested_at IS NULL FROM workflow
         WHERE (application_id,id)=($1,$2) FOR SHARE",
    )
    .bind(run.application_id.0)
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    if live != Some(true) {
        return Ok(false);
    }
    Ok(sqlx::query_scalar(
        "SELECT coalesce((SELECT state='waiting' FROM workflow_call
             WHERE (application_id,child_workflow_id)=($1,$2) FOR SHARE), true)
             AND NOT workflow_cancel_pending($1,$2)",
    )
    .bind(run.application_id.0)
    .bind(id)
    .fetch_one(conn)
    .await?)
}

// A locking statement can evaluate its WHERE clause before waiting on an unchanged row.
pub(crate) async fn lock_run_fence(
    conn: &mut PgConnection,
    run: RunFence,
) -> Result<(), StoreError> {
    query("SELECT id FROM run WHERE (application_id, id, fence) = ($1, $2, $3) FOR NO KEY UPDATE")
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .execute(conn)
        .await?;
    Ok(())
}

pub async fn append_run_event(
    pool: &PgPool,
    run: RunFence,
    event_type: &str,
    payload: &Value,
) -> Result<LeaseState, StoreError> {
    append_event(pool, run, event_type, payload, None).await
}

pub async fn append_context_compaction(
    pool: &PgPool,
    run: RunFence,
    compaction: &ContextCompaction,
) -> Result<LeaseState, StoreError> {
    let payload = serde_json::to_value(compaction)?;
    append_run_event(pool, run, "context.compacted", &payload).await
}

pub enum BoxMutationEvent {
    Requested,
    Completed { uncertain: bool },
}

/// The request event already exists. Arm its mutation marker only under the new, attached fence.
pub async fn begin_resumed_box_call(
    pool: &PgPool,
    run: RunFence,
    call: Uuid,
    mutation: bool,
) -> Result<LeaseState, StoreError> {
    let mut tx = pool.begin().await?;
    let ledger = Guard::for_fence(&mut tx, run).await?;
    if let Some(guard) = &ledger
        && guard.authority().is_some()
    {
        let name:Option<String>=query_scalar("SELECT payload->>'name' FROM run_event WHERE (application_id,run_id)=($1,$2) AND type='tool.requested' AND payload->>'toolCallId'=$3 ORDER BY seq DESC LIMIT 1")
          .bind(run.application_id.0).bind(run.run_id.0).bind(call.to_string()).fetch_optional(&mut *tx).await?;
        if name.is_none_or(|n| !guard.permits_tool(&n, mutation)) {
            return Ok(LeaseState::CancelRequested);
        }
    }
    let cancelled: Option<bool> = query_scalar(
        "UPDATE run SET box_mutation_in_flight = CASE WHEN $5 AND cancel_requested_at IS NULL THEN $4 END
         WHERE (application_id,id,fence)=($1,$2,$3) AND status='running'
           AND box_attached_fence=fence AND box_mutation_in_flight IS NULL
           AND box_wait_tool_call_id=$4 AND box_resume_consumed
           AND lease_expires_at>clock_timestamp() AND (execution_deadline_at>clock_timestamp() OR (execution_deadline_at IS NULL AND paused_budget IS NULL))
         RETURNING cancel_requested_at IS NOT NULL")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(call).bind(mutation)
        .fetch_optional(&mut *tx).await?;
    if let Some(guard) = ledger
        && !guard.permits(&mut tx, run).await?
    {
        return Ok(LeaseState::CancelRequested);
    }
    tx.commit().await?;
    Ok(cancelled.into())
}

/// Commit the original request's completion and replay slot together. Until
/// then recovery either keeps the request open or fences an unknown write.
pub async fn complete_resumed_call(
    pool: &PgPool,
    run: RunFence,
    box_call: Option<Uuid>,
    event: &Value,
    result: &Value,
) -> Result<crate::run_steps::AppendStep, StoreError> {
    use crate::run_steps::{AppendStep, StepKind, append_locked};
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let written = query(
        "WITH completed AS (
            UPDATE run SET box_wait_tool_call_id=NULL, box_wait_fence=NULL, wait_generation=NULL,
                box_resume_consumed=false, box_mutation_in_flight=NULL,
                last_event_seq=last_event_seq+1, updated_at=clock_timestamp()
            WHERE (application_id,id,fence)=($1,$2,$3) AND status='running'
              AND box_wait_tool_call_id IS NOT DISTINCT FROM $4
              AND ($4 IS NULL OR (box_resume_consumed AND box_attached_fence=fence))
              AND (box_mutation_in_flight IS NULL OR box_mutation_in_flight=$4)
              AND lease_expires_at>clock_timestamp()
            RETURNING last_event_seq
         ) INSERT INTO run_event(application_id,run_id,seq,type,payload)
            SELECT $1,$2,last_event_seq,'tool.completed',$5 FROM completed",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(box_call)
    .bind(event)
    .execute(&mut *tx)
    .await?;
    if written.rows_affected() == 0 {
        return Ok(AppendStep::FenceLost);
    }
    let saved = append_locked(&mut tx, run, StepKind::ToolResult, result).await?;
    if !matches!(saved, AppendStep::FenceLost) {
        tx.commit().await?;
    }
    Ok(saved)
}

pub async fn append_box_mutation_event(
    pool: &PgPool,
    run: RunFence,
    operation: Uuid,
    event: BoxMutationEvent,
    payload: &Value,
) -> Result<LeaseState, StoreError> {
    let (event_type, change) = match event {
        BoxMutationEvent::Requested => ("tool.requested", Some((operation, true))),
        BoxMutationEvent::Completed { uncertain } => {
            ("tool.completed", (!uncertain).then_some((operation, false)))
        }
    };
    append_event(pool, run, event_type, payload, change).await
}

async fn credit_usage(
    conn: &mut PgConnection,
    run: RunFence,
    next_seq: i32,
    usage: &Value,
) -> Result<Option<String>, StoreError> {
    Ok(query_scalar(
        "SELECT CASE WHEN o->>'basis' = 'run_cumulative'
                  OR (o->>'basis' = 'request_delta' AND o->>'sourceSequence' IS NOT NULL) THEN
                record_credit_usage($1, NULL, $2, NULL, NULL, o->>'basis',
                  (o->>'epoch')::bigint, COALESCE((o->>'sourceSequence')::bigint, $3),
                  o->>'sourceSequence' IS NOT NULL,
                  (o->>'inputTotalTokens')::bigint, (o->>'outputTotalTokens')::bigint,
                  COALESCE(o->>'finality' = 'final' AND o->>'coverage' = 'complete'
                    AND o->>'type' = 'measured' AND o->>'inputTotalTokens' IS NOT NULL
                    AND o->>'outputTotalTokens' IS NOT NULL, false), false)
             END FROM (SELECT $4::jsonb #> '{usage,observation}' AS o) report",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(i64::from(next_seq))
    .bind(usage)
    .fetch_one(conn)
    .await?)
}

async fn append_event(
    pool: &PgPool,
    run: RunFence,
    event_type: &str,
    payload: &Value,
    box_mutation: Option<(Uuid, bool)>,
) -> Result<LeaseState, StoreError> {
    let mut tx = pool.begin().await?;
    let ledger = Guard::for_fence(&mut tx, run).await?;
    lock_run_fence(&mut tx, run).await?;
    let usage = (event_type == "usage.reported").then_some(payload);
    if let Some(usage) = usage {
        let locked: Option<(i32, bool)> = query_as(
            "SELECT last_event_seq + 1, cancel_requested_at IS NOT NULL
             FROM run WHERE application_id = $1 AND id = $2
             AND fence = $3 AND status = 'running' AND lease_expires_at > clock_timestamp()",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((next_seq, cancelled)) = locked else {
            return Ok(LeaseState::FenceLost);
        };
        let accounting = credit_usage(&mut tx, run, next_seq, usage).await?;
        if matches!(accounting.as_deref(), Some("replayed" | "conflict")) {
            let owned: bool = query_scalar(
                "SELECT lease_expires_at > clock_timestamp() FROM run
                 WHERE application_id = $1 AND id = $2",
            )
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .fetch_one(&mut *tx)
            .await?;
            if !owned {
                return Ok(LeaseState::FenceLost);
            }
            tx.commit().await?;
            return Ok(Some(cancelled).into());
        }
    }

    let cancelled: Option<bool> = query_scalar(
        "WITH skipped AS (
             SELECT TRUE AS cancelled FROM run WHERE (application_id, id, fence) = ($1, $2, $3)
               AND status = 'running' AND lease_expires_at > clock_timestamp()
               AND $4 IN ('text.started', 'text.delta', 'text.completed')
               AND cancel_requested_at IS NOT NULL
         ), allocated AS (
             UPDATE run SET last_event_seq = last_event_seq + 1, updated_at = clock_timestamp(),
                 input_tokens = CASE WHEN report.observation IS NOT NULL THEN report.input_tokens
                     ELSE COALESCE(report.input_tokens, run.input_tokens) END,
                 output_tokens = CASE WHEN report.observation IS NOT NULL THEN report.output_tokens
                     ELSE COALESCE(report.output_tokens, run.output_tokens) END,
                 usage_observation = COALESCE(report.observation, run.usage_observation),
                 box_mutation_in_flight = CASE
                     WHEN $8 AND cancel_requested_at IS NULL THEN $7
                     WHEN NOT $8 AND box_mutation_in_flight = $7 THEN NULL
                     ELSE box_mutation_in_flight END
             FROM (SELECT ($6::jsonb #>> '{usage,inputTokens}')::int AS input_tokens,
                          ($6::jsonb #>> '{usage,outputTokens}')::int AS output_tokens,
                          NULLIF($6::jsonb #> '{usage,observation}', 'null'::jsonb) AS observation) report
             WHERE application_id = $1 AND id = $2 AND fence = $3
               AND status = 'running' AND lease_expires_at > clock_timestamp() AND NOT EXISTS (SELECT 1 FROM skipped)
             RETURNING application_id, last_event_seq, cancel_requested_at IS NOT NULL AS cancelled
         ), inserted AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, $2, last_event_seq, $4,
                    $5
             FROM allocated
             RETURNING (SELECT cancelled FROM allocated) AS cancelled
         )
         SELECT cancelled FROM inserted UNION ALL SELECT cancelled FROM skipped",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(event_type)
    .bind(payload)
    .bind(usage)
    .bind(box_mutation.map(|(id, _)| id))
    .bind(box_mutation.is_some_and(|(_, requested)| requested))
    .fetch_optional(&mut *tx)
    .await?;
    if cancelled.is_some() {
        crate::evidence::record_intervention(&mut tx, run, event_type, payload).await?;
        let mutation = matches!(box_mutation, Some((_, true)));
        if mutation || event_type == "tool.requested" {
            let name = payload["name"].as_str().unwrap_or_default();
            let allowed = match ledger {
                Some(guard) => {
                    guard.permits_tool(name, mutation) && guard.permits(&mut tx, run).await?
                }
                None => !Guard::planning_tool(name),
            };
            if !allowed {
                return Ok(LeaseState::CancelRequested);
            }
        }
        tx.commit().await?;
    }
    Ok(cancelled.into())
}

pub(crate) mod split_answers;

pub enum Finished {
    Succeeded(RunResult),
    SucceededWithHistory(RunResult, HistoryTurn),
    Failed(RunFailure),
    FailedWithProviderDetail(RunFailure, Box<ProviderFailureDetail>),
    RequestRejected(RunFailure, Box<ProviderFailureDetail>),
    Cancelled,
    NeedsAttention,
}

#[derive(Debug, PartialEq, Eq)]
pub enum FinishState {
    Finished,
    FenceLost,
    HistoryMismatch,
}

pub async fn finish_run(
    pool: &PgPool,
    run: RunFence,
    outcome: Finished,
) -> Result<FinishState, StoreError> {
    finish_run_with_context(pool, run, outcome, ContextTrimmed::default()).await
}

pub async fn finish_run_with_context(
    pool: &PgPool,
    run: RunFence,
    outcome: Finished,
    context_trimmed: ContextTrimmed,
) -> Result<FinishState, StoreError> {
    finish_run_with_history(pool, run, outcome, context_trimmed, None).await
}

pub async fn finish_run_with_history(
    pool: &PgPool,
    run: RunFence,
    outcome: Finished,
    context_trimmed: ContextTrimmed,
    mut partial: Option<PartialTurn>,
) -> Result<FinishState, StoreError> {
    let mut tx = pool.begin().await?;
    let ledger = Guard::for_fence(&mut tx, run).await?;
    if let Some(guard) = &ledger {
        guard.lock_split_runs(&mut tx).await?;
    }
    lock_run_fence(&mut tx, run).await?;
    // A duration threshold may first be crossed at commit. Decide before
    // writing any history, while the same fence still owns the run.
    let stopped = crate::run_anomalies::evaluate(&mut tx, run, None, true).await?;
    let outcome = if let Some(guard) = &ledger
        && !matches!(
            outcome,
            Finished::NeedsAttention | Finished::Succeeded(_) | Finished::SucceededWithHistory(..)
        )
        && let Some(failure) = guard.exhaustion(&mut tx).await?
    {
        Finished::Failed(failure)
    } else {
        outcome
    };
    let mut outcome = match outcome {
        Finished::Succeeded(_) | Finished::SucceededWithHistory(..) if stopped => {
            if let Finished::SucceededWithHistory(_, turn) = outcome {
                partial = Some(PartialTurn::from_answer(turn));
            }
            Finished::Failed(RunFailure {
                code: FailureCode::AnomalyDetected,
                message: "The run reached a configured anomaly threshold.".into(),
                reason: None,
            })
        }
        outcome => outcome,
    };
    let shared = ledger.as_ref().filter(|g| g.shared());
    let answer = match &outcome {
        Finished::SucceededWithHistory(result, turn) => Some((result, Some(turn))),
        Finished::Succeeded(result) if shared.is_some() => Some((result, None)),
        _ => None,
    };
    if let Some((result, turn)) = answer {
        let Some((pending_write, waiting)) =
            split_answers::check(&mut tx, run, turn.map(|t| t.session_id)).await?
        else {
            let Some(turn) = turn else {
                return Ok(FinishState::FenceLost);
            };
            return Ok(match committed_turn_matches(&mut tx, run, turn).await? {
                Some(true) => FinishState::Finished,
                Some(false) => FinishState::HistoryMismatch,
                None => FinishState::FenceLost,
            });
        };
        if !pending_write
            && waiting
            && let Some(guard) = shared
        {
            let state =
                split_answers::park(&mut tx, guard, run, result, turn, context_trimmed).await?;
            if state == FinishState::Finished {
                if let Finished::SucceededWithHistory(_, turn) = outcome {
                    PartialTurn::from_answer(turn).stage(&mut tx, run).await?;
                }
                tx.commit().await?;
            }
            return Ok(state);
        }
        if pending_write && let Finished::SucceededWithHistory(_, turn) = outcome {
            partial = Some(PartialTurn::from_answer(turn));
            outcome = Finished::NeedsAttention;
        } else {
            outcome = commit_answer(&mut tx, run, outcome, pending_write).await?;
        }
    }
    let success = matches!(
        outcome,
        Finished::Succeeded(_) | Finished::SucceededWithHistory(..)
    );
    let rejected = matches!(outcome, Finished::RequestRejected(..));
    let state = write_run_outcome(&mut tx, run, outcome, context_trimmed, None).await?;
    if !success && let Some(partial) = partial {
        let saved = save_interruption(&mut tx, run, partial, &state, rejected).await?;
        if saved != FinishState::Finished || state == FinishState::FenceLost {
            return Ok(saved);
        }
    }
    if state == FinishState::Finished {
        if let Some(guard) = ledger
            && !guard.finish(&mut tx, run, success).await?
        {
            return Ok(FinishState::FenceLost);
        }
        tx.commit().await?;
    }
    Ok(state)
}

// Read back the status chosen by write_run_outcome under the same row lock.
// A retry can only confirm a previously committed turn, never append one.
async fn save_interruption(
    conn: &mut PgConnection,
    run: RunFence,
    partial: PartialTurn,
    state: &FinishState,
    rejected: bool,
) -> Result<FinishState, StoreError> {
    let status: Option<String> = query_scalar(
        "SELECT status::text FROM run WHERE (application_id,id,fence,session_id)=($1,$2,$3,$4)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(partial.turn.session_id.0)
    .fetch_optional(&mut *conn)
    .await?;
    let ending = match status.as_deref() {
        Some("needs_attention") if *state == FinishState::Finished => {
            partial.stage(conn, run).await?;
            return Ok(FinishState::Finished);
        }
        Some("cancelled") => Ending::Cancelled,
        Some("failed") if rejected => Ending::RequestRejected,
        Some("failed") => Ending::Failed,
        _ => return Ok(FinishState::FenceLost),
    };
    let turn = partial.finish(ending)?;
    if *state == FinishState::FenceLost {
        return Ok(match committed_turn_matches(conn, run, &turn).await? {
            Some(true) => FinishState::Finished,
            Some(false) => FinishState::HistoryMismatch,
            None => FinishState::FenceLost,
        });
    }
    Ok(if append_turn(conn, run, &turn).await? {
        FinishState::Finished
    } else {
        FinishState::HistoryMismatch
    })
}

async fn commit_answer(
    conn: &mut PgConnection,
    run: RunFence,
    outcome: Finished,
    pending_write: bool,
) -> Result<Finished, StoreError> {
    if pending_write {
        return Ok(Finished::NeedsAttention);
    }
    let Finished::SucceededWithHistory(result, turn) = outcome else {
        return Ok(outcome);
    };
    if !append_turn(conn, run, &turn).await? {
        return Ok(Finished::Failed(RunFailure {
            code: FailureCode::Internal,
            message: "The session history changed during the run.".into(),
            reason: None,
        }));
    }
    Ok(Finished::Succeeded(result))
}

// Approval events can appear between a tool request and its completion.
macro_rules! pending_tool_call {
    () => {
        "(SELECT CASE WHEN e.type = 'tool.requested' THEN payload->>'toolCallId' END
          FROM run_event e WHERE (e.application_id, e.run_id) = (r.application_id, r.id)
            AND e.type IN ('tool.requested', 'tool.completed')
          ORDER BY e.seq DESC LIMIT 1)"
    };
}

async fn write_run_outcome(
    conn: &mut PgConnection,
    run: RunFence,
    outcome: Finished,
    context_trimmed: ContextTrimmed,
    generation: Option<Uuid>,
) -> Result<FinishState, StoreError> {
    let (status, result, failure, provider_detail) = match outcome {
        Finished::Succeeded(result) | Finished::SucceededWithHistory(result, _) => {
            ("succeeded", Some(json!(result)), None, None)
        }
        Finished::Failed(failure) => ("failed", None, Some(json!(failure)), None),
        Finished::FailedWithProviderDetail(failure, detail)
        | Finished::RequestRejected(failure, detail) => (
            "failed",
            None,
            Some(json!(failure)),
            Some(sqlx::types::Json(detail)),
        ),
        Finished::Cancelled => ("cancelled", None, None, None),
        Finished::NeedsAttention => ("needs_attention", None, None, None),
    };
    let written = query(concat!(
         "WITH terminal AS (
             SELECT r.application_id, r.id, ", pending_tool_call!(), " AS pending_tool,
                    CASE WHEN ", unresolved_write!(), " OR $4 = 'needs_attention' THEN 'needs_attention'
                         WHEN r.cancel_requested_at IS NOT NULL AND $4 <> 'succeeded' AND NOT (r.execution_node_id IS NOT NULL AND coalesce($6::jsonb->>'code','')='resource_exhausted') THEN 'cancelled'
                         ELSE $4 END AS status
             FROM run r WHERE r.application_id = $1 AND r.id = $2 AND r.fence = $3
               AND (($9::uuid IS NULL AND r.status = 'running' AND r.lease_expires_at > clock_timestamp())
                 OR (r.status='waiting_mcp_task' AND r.wait_generation=$9 AND r.cancel_requested_at IS NULL))
         ), finished AS (
             UPDATE run r SET status = terminal.status::run_status,
                 wait_generation = CASE WHEN $9 IS NULL THEN r.wait_generation END,
                 result = CASE WHEN terminal.status = 'succeeded' THEN $5::jsonb END,
                 failure_code = CASE WHEN terminal.status = 'failed' THEN $6::jsonb->>'code' END,
                 failure_message = CASE WHEN terminal.status = 'failed' THEN $6::jsonb->>'message' END,
                 failure_reason = CASE WHEN terminal.status = 'failed' THEN $6::jsonb->>'reason' END,
                 provider_detail = CASE WHEN terminal.status = 'failed' THEN $8::jsonb END,
                 attention = CASE WHEN terminal.status = 'needs_attention' THEN 'recovery_unsupported' END,
                 attention_at = CASE WHEN terminal.status = 'needs_attention' THEN clock_timestamp() END,
                 finished_at = CASE WHEN terminal.status <> 'needs_attention' THEN clock_timestamp() END,
                 lease_owner = NULL, lease_expires_at = NULL, gateway_write_in_flight = NULL,
                 box_mutation_in_flight = NULL,
                 last_event_seq = last_event_seq + 1 + (terminal.pending_tool IS NOT NULL)::int,
                 updated_at = clock_timestamp()
             FROM terminal WHERE (r.application_id, r.id) = (terminal.application_id, terminal.id)
               AND ($9 IS NOT NULL OR r.lease_expires_at > clock_timestamp())
             RETURNING r.application_id, r.id, r.fence, r.last_event_seq, r.status, r.workflow_id,
                       terminal.pending_tool, r.result, r.failure_message, r.finished_at
         ), measured AS (
             UPDATE run_metrics m SET succeeded_at=f.finished_at FROM finished f
             WHERE (m.application_id,m.run_id)=(f.application_id,f.id) AND f.status='succeeded'
               AND f.workflow_id IS NULL AND NOT EXISTS (
                   SELECT FROM team_turn WHERE (application_id,run_id)=(f.application_id,f.id))
         ), ended AS (
             UPDATE attempt a SET ended_at = clock_timestamp() FROM finished f
             WHERE a.run_id = f.id AND a.fence = f.fence AND a.ended_at IS NULL
         ), released AS (
             DELETE FROM provider_run_permit p USING finished f
             WHERE (p.application_id, p.run_id, p.fence) = (f.application_id, f.id, f.fence)
         ), unresolved AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                    jsonb_build_object('toolCallId', pending_tool, 'outcome', 'uncertain')
             FROM finished WHERE pending_tool IS NOT NULL
         )
         INSERT INTO run_event (application_id, run_id, seq, type, payload) SELECT application_id, id, last_event_seq,
             CASE status WHEN 'needs_attention' THEN 'status.changed' ELSE 'run.' || status::text END,
             CASE status WHEN 'succeeded' THEN jsonb_build_object('result', result)
                         WHEN 'failed' THEN jsonb_build_object('failure', $6::jsonb)
                         WHEN 'needs_attention' THEN '{\"status\":\"needs_attention\"}'::jsonb ELSE '{}'::jsonb END
             || COALESCE($7::jsonb, '{}'::jsonb)
         FROM finished",
    ))
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(status)
    .bind(result)
    .bind(failure)
    .bind((!context_trimmed.is_empty()).then(|| json!({ "contextTrimmed": context_trimmed })))
    .bind(provider_detail)
    .bind(generation)
    .execute(conn)
    .await?;
    Ok(if written.rows_affected() == 0 {
        FinishState::FenceLost
    } else {
        FinishState::Finished
    })
}

pub async fn recover_expired_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<u64, StoreError> {
    let mut recovered = recover_expired_for_adapter(pool, application, ADAPTER).await?;
    if MAINTENANCE_POLICIES.contains(&ROOT_LEDGER) {
        crate::ledger::maintain(pool, application).await?;
        recovered += recover_ledger_runs(pool, application).await?;
    }
    expire_recovered_queue(pool, application).await?;
    crate::settlements::publish_pending(pool, application, 100).await?;
    Ok(recovered)
}

async fn expire_recovered_queue(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let written = query_as::<_, (Uuid,Uuid)>(
        "WITH due AS (
             SELECT application_id, id FROM run r
             WHERE ($1::uuid IS NULL OR r.application_id = $1) AND r.status = 'queued'
               AND r.execution_policy_version = ANY($2)
               AND (r.recovery_count > 0 OR r.durable_fence IS NOT NULL)
               AND r.sealed_continuation IS NULL
               AND r.execution_deadline_at <= clock_timestamp()
               AND NOT EXISTS (SELECT FROM run_mcp_task t
                               WHERE (t.application_id, t.run_id) = (r.application_id, r.id))
             ORDER BY r.execution_deadline_at, r.id LIMIT 100 FOR NO KEY UPDATE SKIP LOCKED
         ), failed AS (
             UPDATE run r SET status = 'failed', failure_code = 'deadline_exceeded', failure_reason = 'deadline',
                 failure_message = 'The run exceeded its deadline.', finished_at = clock_timestamp(),
                 updated_at = clock_timestamp(), last_event_seq = last_event_seq + 1
             FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)
             RETURNING r.application_id, r.id, r.last_event_seq, r.failure_code, r.failure_message, r.failure_reason
         ), undispatched AS (
             DELETE FROM outbox o USING failed f WHERE o.run_id = f.id AND o.topic = 'run.dispatch'
         )
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, last_event_seq, 'run.failed',
                jsonb_build_object('failure', jsonb_strip_nulls(jsonb_build_object('code', failure_code, 'message', failure_message, 'reason', failure_reason)))
         FROM failed RETURNING application_id,run_id",
    )
    .bind(application.map(|app| app.0))
    .bind(LEGACY_POLICIES)
    .fetch_all(&mut *tx)
    .await?;
    for (app, id) in written {
        crate::session_history::finish_wait(&mut tx, ApplicationId(app), RunId(id)).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn recover_expired_for_adapter(
    pool: &PgPool,
    application: Option<ApplicationId>,
    adapter: &str,
) -> Result<u64, StoreError> {
    recover_batch(pool, application, adapter, None).await
}

pub async fn recover_ledger_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<u64, StoreError> {
    let rows: Vec<(Uuid, Uuid, bool)> = query_as(
        "SELECT r.application_id,r.id,e.ledger_format=2 FROM run r
        JOIN execution_root e ON (e.application_id,e.id)=(r.application_id,r.execution_root_id)
        WHERE ($1::uuid IS NULL OR r.application_id=$1) AND (e.kind='run' OR e.ledger_format=2)
        AND r.execution_policy_version IN ('root-ledger-v1','root-ledger-v2')
        AND r.status='running' AND r.lease_expires_at<=statement_timestamp()
        ORDER BY r.lease_expires_at,r.id LIMIT 100",
    )
    .bind(application.map(|a| a.0))
    .fetch_all(pool)
    .await?;
    let mut count = 0;
    for (app, id, shared) in rows {
        let app = ApplicationId(app);
        if shared {
            crate::ledger::provider::recover_abandoned(pool, app, RunId(id)).await?;
        }
        let mut tx = pool.begin().await?;
        let Some(guard) = Guard::lock(&mut tx, app, RunId(id)).await? else {
            continue;
        };
        guard.lock_split_runs(&mut tx).await?;
        if recover_batch(&mut *tx, Some(app), ADAPTER, Some(id)).await? == 0 {
            continue;
        }
        guard.recovered(&mut tx, RunId(id)).await?;
        tx.commit().await?;
        count += 1;
    }
    Ok(count)
}

async fn recover_batch<'e>(
    executor: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
    application: Option<ApplicationId>,
    adapter: &str,
    ledger: Option<Uuid>,
) -> Result<u64, StoreError> {
    let written = query(concat!(
        "WITH due AS (SELECT r.application_id, r.id, coalesce(", pending_tool_call!(), ", parked_tool_call(r.application_id,r.id)::text) AS pending_tool,
             r.gateway_version IS NOT NULL AND r.gateway_fenced_token IS NULL AS rotated,
             r.box_wait_tool_call_id IS NOT NULL AS resuming_box,
             r.cancel_requested_at IS NOT NULL AS cancelled,
             (SELECT e.stop_reason FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id) AND e.stop_reason IN ('wall','execution','human_wait')) AS exhaustion,
             r.durable_fence IS NOT NULL AS protected,
             (r.durable_fence IS NOT NULL AND r.step_sequence > 0) AS durable,
             (r.execution_deadline_at <= clock_timestamp()) IS TRUE AS past_deadline,
             r.graceful_release, r.ledger_unresumable,
             r.recovery_count >= 3 AND NOT r.graceful_release AS exhausted,
             ", unsafe_recovery!(), " AS pending_write,
             EXISTS (SELECT FROM run_step s
                WHERE (s.application_id, s.run_id) = (r.application_id, r.id)
                  AND s.kind = 'local_workspace_change') AS local_workspace_change FROM run r",
        eligible_profile!(plain_agent_run!("")),
        "AND r.status = 'running'
           AND (( $4::uuid IS NULL AND r.execution_node_id IS NULL AND r.execution_policy_version = ANY($3))
                OR (r.id=$4 AND r.execution_policy_version IN ('root-ledger-v1','root-ledger-v2')))
           AND r.lease_expires_at <= clock_timestamp()
         ORDER BY r.lease_expires_at, r.id LIMIT 100 FOR NO KEY UPDATE OF r SKIP LOCKED
         ), resolved AS (
             SELECT *, CASE
                 WHEN pending_write OR (NOT durable AND NOT cancelled AND NOT rotated) THEN 'needs_attention'
                 WHEN exhaustion IS NOT NULL THEN 'failed' WHEN cancelled THEN 'cancelled'
                 WHEN local_workspace_change OR ledger_unresumable THEN 'needs_attention'
                 WHEN rotated OR past_deadline OR exhausted THEN 'failed'
                 WHEN resuming_box THEN 'waiting_mcp_task'
                 ELSE 'queued' END::run_status AS next_status,
                 CASE WHEN exhaustion IS NOT NULL THEN 'resource_exhausted' WHEN rotated THEN 'tool_gateway_unavailable' WHEN past_deadline THEN 'deadline_exceeded' ELSE 'interrupted' END AS failure
             FROM due
         ), expired AS (
             UPDATE run r SET status = due.next_status,
                 attention = CASE WHEN due.next_status = 'needs_attention' THEN 'recovery_unsupported' END,
                 attention_at = CASE WHEN due.next_status = 'needs_attention' THEN clock_timestamp() END,
                 finished_at = CASE WHEN due.next_status IN ('failed', 'cancelled') THEN clock_timestamp() END,
                 failure_code = CASE WHEN due.next_status = 'failed' THEN due.failure END,
                 failure_reason = CASE WHEN due.next_status='failed' AND due.exhaustion IS NOT NULL THEN due.exhaustion WHEN due.next_status = 'failed' AND due.failure = 'deadline_exceeded' THEN 'deadline' END,
                 failure_message = CASE WHEN due.next_status = 'failed' THEN
                     CASE WHEN due.exhaustion IS NOT NULL THEN 'The execution reached its time limit.' WHEN due.rotated THEN 'The gateway registration changed.' WHEN due.past_deadline THEN 'The run exceeded its deadline.'
                          ELSE 'The run exceeded its automatic recovery limit.' END END,
                 recovery_count = recovery_count + (due.next_status IN ('queued','waiting_mcp_task') AND NOT due.graceful_release)::int,
                 graceful_release = false,
                 durable_fence = CASE WHEN due.protected THEN fence + 1 END,
                 fence = fence + 1, lease_owner = NULL, lease_expires_at = NULL,
                 gateway_write_in_flight = NULL,
                 box_mutation_in_flight = NULL,
                 last_event_seq = last_event_seq + 1 + (due.pending_tool IS NOT NULL AND due.next_status NOT IN ('queued','waiting_mcp_task'))::int,
                 updated_at = clock_timestamp()
             FROM resolved due WHERE (r.application_id, r.id) = (due.application_id, due.id)
             RETURNING r.application_id, r.id, r.last_event_seq, r.status, r.fence,
                       r.failure_code, r.failure_message, r.failure_reason, due.pending_tool, due.pending_write
         ), ended AS (
             UPDATE attempt a SET ended_at = clock_timestamp() FROM expired e
             WHERE a.run_id = e.id AND a.fence = e.fence - 1 AND a.ended_at IS NULL
         ), released AS (
             DELETE FROM provider_run_permit p USING expired e
             WHERE (p.application_id, p.run_id) = (e.application_id, e.id) AND p.fence < e.fence
         ), dispatched AS (
             INSERT INTO outbox (run_id, topic, eligible_at)
             SELECT id, 'run.dispatch', clock_timestamp() FROM expired WHERE status IN ('queued','waiting_mcp_task')
         ), unresolved AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                    jsonb_build_object('toolCallId', pending_tool,
                        'outcome', CASE WHEN pending_write OR status = 'needs_attention'
                                        THEN 'uncertain' ELSE 'failed' END)
             FROM expired WHERE pending_tool IS NOT NULL AND status NOT IN ('queued','waiting_mcp_task')
         )
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, last_event_seq,
                CASE status WHEN 'cancelled' THEN 'run.cancelled'
                            WHEN 'failed' THEN 'run.failed' ELSE 'status.changed' END,
                CASE status WHEN 'cancelled' THEN '{}'::jsonb
                            WHEN 'waiting_mcp_task' THEN jsonb_build_object('status','waiting','waitReason','box')
                            WHEN 'failed' THEN jsonb_build_object('failure',
                                jsonb_strip_nulls(jsonb_build_object('code', failure_code, 'message', failure_message, 'reason', failure_reason)))
                            ELSE jsonb_build_object('status', status) END
         FROM expired"
    ))
    .bind(adapter)
    .bind(application.map(|app| app.0))
    .bind(LEGACY_POLICIES)
    .bind(ledger).execute(executor)
    .await?;
    Ok(written.rows_affected())
}

// The due selectors lock compatible roots before locking runs. Retire the
// corresponding slots in the same transaction as the terminal events.
async fn retire_maintenance(
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    rows: Vec<(Uuid, Uuid, bool)>,
) -> Result<u64, StoreError> {
    let count = rows.len() as u64;
    for (app, id, ledger) in rows {
        crate::session_history::finish_wait(&mut tx, ApplicationId(app), RunId(id)).await?;
        if ledger && let Some(guard) = Guard::lock(&mut tx, ApplicationId(app), RunId(id)).await? {
            guard.retire(&mut tx).await?;
        }
    }
    tx.commit().await?;
    Ok(count)
}

pub async fn expire_queued_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
    max_queue_ms: i32,
) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    let written = query_as::<_, (Uuid, Uuid, bool)>(concat!(
        "WITH due AS (SELECT r.application_id, r.id, workflow_deadline(w.deadline_at,w.paused_budget) <= statement_timestamp() AS expired
         FROM run r LEFT JOIN workflow w ON (w.application_id, w.id) = (r.application_id, r.workflow_id)",
        eligible_profile!(),
        "AND r.status = 'queued' AND r.step_sequence = 0 AND r.execution_deadline_at IS NULL
         AND r.execution_policy_version = ANY($4)
          AND (r.execution_node_id IS NULL OR EXISTS (
               SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
               AND (e.kind='run' OR e.ledger_format=2) AND e.state='open' AND e.wall_deadline_at>statement_timestamp()
               FOR NO KEY UPDATE SKIP LOCKED))
         AND (workflow_deadline(w.deadline_at,w.paused_budget) <= statement_timestamp() OR r.created_at <= clock_timestamp() - ",
        queue_timeout_ms!("$3"),
        " * interval '1 ms')
         ORDER BY r.created_at, r.id LIMIT 100 FOR NO KEY UPDATE OF r SKIP LOCKED
         ), expired AS (
             UPDATE run r SET status = 'failed',
                 failure_code = CASE WHEN due.expired THEN 'deadline_exceeded' ELSE 'queue_timeout' END,
                 failure_reason = CASE WHEN due.expired THEN 'deadline' END,
                 failure_message = CASE WHEN due.expired THEN 'The run exceeded its deadline.'
                                        ELSE 'The run waited in the queue for too long.' END,
                 finished_at = clock_timestamp(), last_event_seq = last_event_seq + 1,
                 updated_at = clock_timestamp()
             FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)
             RETURNING r.application_id, r.id, r.execution_node_id, r.last_event_seq, r.failure_code, r.failure_message, r.failure_reason
         ), consumed AS (
             DELETE FROM outbox o USING expired e WHERE o.run_id = e.id AND o.topic = 'run.dispatch'
         ), events AS (
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, last_event_seq, 'run.failed',
                jsonb_build_object('failure', jsonb_strip_nulls(jsonb_build_object('code', failure_code, 'message', failure_message, 'reason', failure_reason)))
         FROM expired
         ) SELECT application_id,id,execution_node_id IS NOT NULL FROM expired"
    ))
    .bind(ADAPTER)
    .bind(application.map(|app| app.0))
    .bind(max_queue_ms)
    .bind(MAINTENANCE_POLICIES)
    .fetch_all(&mut *tx)
    .await?;
    retire_maintenance(tx, written).await
}

/// Fails queued box runs whose deadline exceeds what every live worker's launcher
/// can host. Without any published box capacity nothing is failed, and such runs
/// wait for the queue timeout as before.
pub async fn fail_unhostable_box_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    let written = query_as::<_, (Uuid, Uuid, bool)>(concat!(
        "WITH hostable AS (
             SELECT max(box_max_run_ms) AS max_run_ms,
                    bool_or(box_named_network) FILTER (WHERE box_max_run_ms IS NOT NULL) AS named_network
             FROM worker_registration
             WHERE expires_at > clock_timestamp() AND NOT draining AND adapters ? $1
         ), due AS (
             SELECT r.application_id, r.id, ", box_lifetime_ms!(), " <= (SELECT max_run_ms FROM hostable) AS lasts,
                    parked_tool_call(r.application_id, r.id) AS tool_call_id,
                    EXISTS (SELECT FROM gateway_operation o
                            WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                              AND o.state = 'task_pending') AS unresolved
             FROM run r",
        eligible_profile!(),
        "AND r.execution_policy_version = ANY($3)
          AND (r.execution_node_id IS NULL OR EXISTS (
               SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
               AND (e.kind='run' OR e.ledger_format=2) AND e.state='open' AND e.wall_deadline_at>statement_timestamp()
               FOR NO KEY UPDATE SKIP LOCKED))
         AND (r.status = 'queued' OR (r.status='waiting_mcp_task' AND r.box_wait_tool_call_id IS NOT NULL)) AND ", needs_box!(), "
         AND (", box_lifetime_ms!(), " > (SELECT max_run_ms FROM hostable)
              OR (s.execution_policy ? 'network' AND NOT (SELECT named_network FROM hostable)))
         ORDER BY r.created_at, r.id LIMIT 100 FOR NO KEY UPDATE OF r SKIP LOCKED
         ), failed AS (
             UPDATE run r SET
                 status = CASE WHEN due.unresolved THEN 'needs_attention'::run_status
                               ELSE 'failed'::run_status END,
                 failure_code = CASE WHEN NOT due.unresolved THEN 'unsupported_capability' END,
                 failure_message = CASE WHEN due.unresolved THEN NULL
                     WHEN due.lasts THEN 'No worker offers a sandbox with named network hosts.'
                     ELSE 'No worker offers a sandbox that lasts as long as the run''s deadline.' END,
                 attention = CASE WHEN due.unresolved THEN 'recovery_unsupported' END,
                 attention_at = CASE WHEN due.unresolved THEN clock_timestamp() END,
                 finished_at = CASE WHEN NOT due.unresolved THEN clock_timestamp() END,
                 fence = r.fence + (due.tool_call_id IS NOT NULL)::int,
                 last_event_seq = r.last_event_seq + 1 + (due.tool_call_id IS NOT NULL)::int,
                 updated_at = clock_timestamp()
             FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)
             RETURNING r.application_id, r.id, r.execution_node_id, r.last_event_seq, r.status, r.failure_code,
                       r.failure_message, due.tool_call_id, due.unresolved, r.fence
         ), stopped_wait AS (
             UPDATE run_partial_turn p SET fence=f.fence FROM failed f
             WHERE f.tool_call_id IS NOT NULL AND (p.application_id,p.run_id,p.fence)=(f.application_id,f.id,f.fence-1)
         ), consumed AS (
             DELETE FROM outbox o USING failed f WHERE o.run_id = f.id AND o.topic = 'run.dispatch'
         ), closed AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                    jsonb_build_object('toolCallId', tool_call_id,
                        'outcome', CASE WHEN unresolved THEN 'uncertain' ELSE 'failed' END)
             FROM failed WHERE tool_call_id IS NOT NULL
         ), events AS (
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, last_event_seq,
                CASE WHEN status = 'failed' THEN 'run.failed' ELSE 'status.changed' END,
                CASE WHEN status = 'failed'
                     THEN jsonb_build_object('failure', jsonb_build_object(
                              'code', failure_code, 'message', failure_message))
                     ELSE '{\"status\":\"needs_attention\"}'::jsonb END
         FROM failed
         ) SELECT application_id,id,execution_node_id IS NOT NULL FROM failed"
    ))
    .bind(ADAPTER)
    .bind(application.map(|app| app.0))
    .bind(MAINTENANCE_POLICIES)
    .fetch_all(&mut *tx)
    .await?;
    retire_maintenance(tx, written).await
}

pub async fn expire_parked_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    let written = query_as::<_, (Uuid, Uuid, bool)>(
        "WITH due AS (
             SELECT r.application_id, r.id, r.fence
             FROM run r JOIN application a ON a.id = r.application_id
             WHERE ($1::uuid IS NULL OR r.application_id = $1)
               AND r.execution_policy_version = ANY($3)
          AND (r.execution_node_id IS NULL OR EXISTS (
               SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
               AND (e.kind='run' OR e.ledger_format=2)
               FOR NO KEY UPDATE SKIP LOCKED))
               AND r.status = 'needs_attention'
               AND r.attention_at < now() - make_interval(hours => a.attention_timeout_hours)
             ORDER BY r.attention_at, r.id
             LIMIT $2 FOR NO KEY UPDATE OF r SKIP LOCKED
         ), expired AS (
             UPDATE run r SET status = 'failed', failure_code = 'attention_expired',
                 failure_message = 'Nobody decided what to do with the run in time.',
                 attention = NULL, attention_at = NULL,
                 finished_at = now(), updated_at = now(), last_event_seq = r.last_event_seq + 1
             FROM due
             WHERE (r.application_id, r.id, r.fence) = (due.application_id, due.id, due.fence)
               AND r.status = 'needs_attention'
             RETURNING r.application_id, r.id, r.execution_node_id, r.last_event_seq, r.failure_code, r.failure_message
         ), events AS (
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, last_event_seq, 'run.failed',
                jsonb_build_object('failure', jsonb_build_object('code', failure_code, 'message', failure_message))
         FROM expired
         ) SELECT application_id,id,execution_node_id IS NOT NULL FROM expired",
    )
    .bind(application.map(|app| app.0))
    .bind(i64::from(limit))
    .bind(MAINTENANCE_POLICIES)
    .fetch_all(&mut *tx)
    .await?;
    retire_maintenance(tx, written).await
}

#[cfg(test)]
mod tests {
    use std::{env, error::Error};

    use patina_contracts::{ApplicationId, ProfileId};
    use serde_json::{Value, json};
    use sqlx::{PgPool, query, query_scalar};
    use uuid::Uuid;

    use crate::{
        connect, migrate,
        runs::{AcceptRunOutcome, RunAdmission, accept_run},
        sessions::{ActorScope, CreateSessionOutcome, create_session},
    };

    use super::{
        ADAPTER, EffectiveSearchMode, EffectiveWebSearch, FinishState, Finished,
        WorkerRegistration, claim_run, finish_run,
    };

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    async fn claim_with_policy(
        pool: &PgPool,
        app: ApplicationId,
        profile: &ProfileId,
        worker: &WorkerRegistration,
        key: &str,
        policy: Option<&Value>,
    ) -> TestResult<EffectiveWebSearch> {
        let scope = ActorScope {
            application_id: app,
            tenant_id: "tenant",
            actor_id: "actor",
        };
        let CreateSessionOutcome::Created(session) =
            create_session(pool, scope, profile, 1, policy).await?
        else {
            return Err("expected session creation".into());
        };
        let input = json!({"kind": "text", "text": "hello"});
        let AcceptRunOutcome::Accepted(_) = accept_run(
            pool,
            &RunAdmission {
                application_id: app,
                session_id: session.id,
                idempotency_key: key,
                request_digest: &[1_u8; 32],
                include_receipt: false,
                input: &input,
                instructions: None,
                output_schema: None,
                deadline_ms: Some(1000),
                max_output_tokens: 128,
                model: None,
                weight: 1,
                unsupported_limit: None,
                options: crate::runs::RunOptions::default(),
            },
        )
        .await?
        else {
            return Err("expected run acceptance".into());
        };
        // Renew per claim: against a remote test database the test outlives one registration.
        worker.heartbeat(pool, 30_000).await?;
        let claimed = claim_run(pool, worker, Some(app), 60_000, 30_000)
            .await?
            .ok_or("expected claimed run")?;
        let effective = claimed.web_search;
        assert_eq!(
            finish_run(pool, claimed.fence, Finished::Cancelled).await?,
            FinishState::Finished
        );
        Ok(effective)
    }

    async fn seed_web_search_fixture(pool: &PgPool) -> TestResult<(ApplicationId, ProfileId)> {
        let name = format!("ws-claim-{}", Uuid::now_v7());
        let app = ApplicationId(
            query_scalar(
                "INSERT INTO application (name, max_active_runs) VALUES ($1, 4) RETURNING id",
            )
            .bind(&name)
            .fetch_one(pool)
            .await?,
        );
        let profile = ProfileId(name.clone());
        query("INSERT INTO profile (id, display_name) VALUES ($1, $1)")
            .bind(&name)
            .execute(pool)
            .await?;
        query(
            "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter, capabilities,
                                           settings, deadline_ms, max_output_tokens)
             VALUES ($1, 1, 'agent', $2, '{}'::jsonb, '{\"model\":\"fixture\"}'::jsonb, 1000, 128)",
        )
        .bind(&name)
        .bind(ADAPTER)
        .execute(pool)
        .await?;
        query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
            .bind(app.0)
            .bind(&name)
            .execute(pool)
            .await?;
        Ok((app, profile))
    }

    #[tokio::test]
    async fn claim_run_computes_effective_web_search() -> TestResult {
        let url = env::var("TEST_DATABASE_URL")
            .map_err(|_| "set TEST_DATABASE_URL to run PostgreSQL integration tests")?;
        let pool = connect(&url)
            .await
            .map_err(|_| "test database connection failed")?;
        migrate(&pool).await?;

        let (app, profile) = seed_web_search_fixture(&pool).await?;
        let worker = WorkerRegistration {
            instance_id: Uuid::now_v7(),
            slots: 1,
            provider_key_id: None,
            subscriptions_resolved: false,
        };
        worker.heartbeat(&pool, 30_000).await?;

        let result: TestResult = async {
            let policy = |web_search: Value| {
                json!({
                    "version": 1,
                    "tools": {"native": "none", "gateway": {"mode": "all"}, "webSearch": web_search}
                })
            };
            assert_eq!(
                claim_with_policy(&pool, app, &profile, &worker, "default-live", None).await?,
                EffectiveWebSearch::Enabled {
                    mode: EffectiveSearchMode::Live,
                    domains: Vec::new(),
                }
            );
            let explicit_off = policy(json!({"mode": "off"}));
            assert_eq!(
                claim_with_policy(
                    &pool,
                    app,
                    &profile,
                    &worker,
                    "explicit-off",
                    Some(&explicit_off),
                )
                .await?,
                EffectiveWebSearch::Off
            );
            let explicit_domains = policy(json!({"mode": "live", "domains": ["example.com"]}));
            assert_eq!(
                claim_with_policy(
                    &pool,
                    app,
                    &profile,
                    &worker,
                    "explicit-domains",
                    Some(&explicit_domains),
                )
                .await?,
                EffectiveWebSearch::Enabled {
                    mode: EffectiveSearchMode::Live,
                    domains: vec!["example.com".into()],
                }
            );
            query("UPDATE application SET max_web_search = 'cached' WHERE id = $1")
                .bind(app.0)
                .execute(&pool)
                .await?;
            assert_eq!(
                claim_with_policy(&pool, app, &profile, &worker, "capped-cached", None).await?,
                EffectiveWebSearch::Enabled {
                    mode: EffectiveSearchMode::Cached,
                    domains: Vec::new(),
                }
            );
            query(
                "UPDATE profile_revision
                 SET settings = '{\"model\":\"fixture\",\"toolPolicy\":{\"gateway\":{\"mode\":\"all\"},\"webSearch\":{\"mode\":\"live\",\"domains\":[\"docs.example.com\"]}}}'::jsonb
                 WHERE profile_id = $1 AND revision = 1",
            )
            .bind(&profile.0)
            .execute(&pool)
            .await?;
            query("UPDATE application SET max_web_search = 'off' WHERE id = $1")
                .bind(app.0)
                .execute(&pool)
                .await?;
            assert_eq!(
                claim_with_policy(&pool, app, &profile, &worker, "capped-off", None).await?,
                EffectiveWebSearch::Off
            );
            Ok(())
        }
        .await;

        worker.expire(&pool).await?;
        result
    }
}
