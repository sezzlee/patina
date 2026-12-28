use serde_json::json;
use sqlx::{PgConnection, PgPool, query, query_scalar};
use uuid::Uuid;

use crate::{StoreError, access::profiles::ADAPTER};

pub const AUTHORITY: &str = "root-ledger-v2";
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

pub(crate) async fn catalog_fleet_ready(
    conn: &mut PgConnection,
    scope: patina_tools::mcp::user_catalog::CatalogScope,
) -> Result<bool, sqlx::Error> {
    use patina_tools::mcp::user_catalog::CatalogScope;
    query("SELECT pg_advisory_xact_lock_shared(hashtextextended('patina.user_catalog',0))")
        .execute(&mut *conn)
        .await?;
    query_scalar(match scope {
        CatalogScope::Session(_) => "SELECT user_catalog_fleet_ready()",
        CatalogScope::Workflow(_) => "SELECT workflow_user_catalog_fleet_ready()",
    })
    .fetch_one(conn)
    .await
}

pub(crate) async fn ledger_fleet_ready(conn: &mut PgConnection) -> Result<bool, sqlx::Error> {
    query_scalar(
        "SELECT coordination_fleet_ready()
         AND EXISTS(SELECT FROM worker_registration WHERE NOT draining AND expires_at>statement_timestamp())",
    )
    .fetch_one(conn)
    .await
}

/// The preflight also runs before migration 0160. Workflow-calling steps
/// and team members depend on this additional fleet capability.
pub async fn nested_workflow_fleet_ready(conn: &mut PgConnection) -> Result<bool, StoreError> {
    let installed: bool =
        query_scalar("SELECT to_regprocedure('nested_workflow_fleet_ready()') IS NOT NULL")
            .fetch_one(&mut *conn)
            .await?;
    Ok(installed
        && query_scalar::<_, bool>("SELECT nested_workflow_fleet_ready()")
            .fetch_one(conn)
            .await?)
}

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

    pub(super) async fn heartbeat_for_adapter(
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

    pub(super) async fn publish(
        &self,
        pool: &PgPool,
        ttl_ms: i32,
        adapter: &str,
        admission: Option<WorkerAdmission>,
    ) -> Result<(), StoreError> {
        let capabilities = json!({
            "executionWorkflowUserCatalogVersion":1, "maintenanceWorkflowUserCatalogVersion":1,
            "executionUserCatalogVersion":1, "maintenanceUserCatalogVersion":1,
            "executionPolicyVersions": [AUTHORITY],
            "maintenancePolicyVersions": [AUTHORITY],
            "nestedWorkflowVersion": NESTED_WORKFLOW_VERSION, "catalogVersion": 1, "teamVersion":1, "splitVersion":1, "planningVersion":1,
            "executionLedgerFormats":[2], "maintenanceLedgerFormats":[2],
            "credentialResolved": self.provider_key_id.is_some(),
            "providerKeyId": self.provider_key_id,
            "subscriptionsResolved": self.subscriptions_resolved
        });
        let adapters = json!({ (adapter): capabilities });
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
