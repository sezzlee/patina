//! Snapshot-only checks. The upgrade and CLI use the schema before the switch.
use super::applications::ApplicationRecord;
use crate::{StoreError, execution::ledger_fleet_ready};
use patina_contracts::admin::{ApplicationReadiness, ExecutionReadiness};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};

pub async fn check(pool: &PgPool) -> Result<ExecutionReadiness, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let result = inspect(&mut tx).await?;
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
