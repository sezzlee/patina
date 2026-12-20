//! Snapshot-only checks. The upgrade and CLI use the schema before the switch.
use super::applications::ApplicationRecord;
use crate::{StoreError, execution::ledger_fleet_ready};
use patina_contracts::admin::{ApplicationReadiness, ExecutionReadiness};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};

/// Optional diagnostic for callers with nested targets. The preflight also
/// runs before migration 0160, and no current profile requires this capability.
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

pub async fn check(pool: &PgPool) -> Result<ExecutionReadiness, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let mut result = inspect(&mut tx).await?;
    // The preflight also runs before 0159. Split is optional and must never
    // block the ledger switch or application updates.
    let installed: bool = query_scalar("SELECT to_regprocedure('split_fleet_ready()') IS NOT NULL")
        .fetch_one(&mut *tx)
        .await?;
    if !installed
        || !query_scalar::<_, bool>("SELECT split_fleet_ready()")
            .fetch_one(&mut *tx)
            .await?
    {
        for app in &mut result.applications {
            let profiles: Vec<String> = query_scalar(
                "SELECT concat(p.profile_id,' revision ',p.revision)
                 FROM application_profile a JOIN profile_revision p USING(profile_id)
                 WHERE a.application_id=$1 AND p.adapter='patina' AND p.adapter_kind='agent'
                   AND p.settings->'split'='true'::jsonb ORDER BY p.profile_id,p.revision",
            )
            .bind(app.application_id.0)
            .fetch_all(&mut *tx)
            .await?;
            for profile in profiles {
                app.blockers.push(format!("Profile {profile} has settings.split enabled but the worker fleet lacks split support"));
            }
        }
    }
    tx.commit().await?;
    Ok(result)
}

pub(crate) async fn inspect(conn: &mut PgConnection) -> Result<ExecutionReadiness, StoreError> {
    let fleet_ready = ledger_fleet_ready(conn).await?;
    let mut applications = Vec::new();
    for app in query_as::<_, ApplicationRecord>(
        "SELECT *, to_jsonb(monthly_budget_usd::text) AS budget FROM application ORDER BY name",
    )
    .fetch_all(&mut *conn)
    .await?
    {
        let mut blockers = blockers(conn, &app).await?;
        if !fleet_ready {
            blockers.push(
                "Worker fleet unavailable or missing ledger execution or maintenance support"
                    .into(),
            );
        }
        applications.push(ApplicationReadiness {
            application_id: app.id,
            name: app.name,
            blockers,
        });
    }
    Ok(ExecutionReadiness {
        fleet_ready,
        applications,
    })
}

pub(super) async fn blockers(
    conn: &mut PgConnection,
    app: &ApplicationRecord,
) -> Result<Vec<String>, StoreError> {
    let mut problems = Vec::new();
    if !app.valid_defaults() {
        problems.push("Missing or invalid rootDefaults".into());
    }
    let service = app.root_service_limit.is_some()
        && app.service_input_token_rate.is_some()
        && app.service_output_token_rate.is_some();
    // A tenant allocation takes precedence even when service units are configured.
    let tenants: Vec<String> = query_scalar(
        "WITH latest AS (
            SELECT DISTINCT ON (tenant_id) tenant_id,revoked,ceiling FROM credit_allocation
            WHERE application_id=$1 ORDER BY tenant_id,revision DESC
         ), known AS (
            SELECT tenant_id FROM latest UNION SELECT tenant_id FROM session
            WHERE application_id=$1 AND deletion_requested_at IS NULL
            UNION SELECT tenant_id FROM workflow WHERE application_id=$1
         )
         SELECT k.tenant_id FROM known k LEFT JOIN latest l USING(tenant_id)
         WHERE CASE WHEN l.tenant_id IS NULL THEN NOT $2
                    ELSE l.revoked OR $3::bigint IS NULL OR l.ceiling<$3 END ORDER BY 1",
    )
    .bind(app.id.0)
    .bind(service)
    .bind(app.root_credit_limit)
    .fetch_all(&mut *conn)
    .await?;
    if !service
        && !query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM credit_allocation WHERE application_id=$1 AND NOT revoked)",
        )
        .bind(app.id.0)
        .fetch_one(&mut *conn)
        .await?
    {
        problems.push("No tenant funding or complete service unit rates".into());
    }
    for tenant in tenants {
        problems.push(format!("Tenant {tenant} lacks funding for the root limit"));
    }
    crate::ledger::authority::readiness::targets(conn, app.id, &mut problems).await?;
    Ok(problems)
}
