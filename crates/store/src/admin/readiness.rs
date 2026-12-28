//! Snapshot-only checks. The upgrade and CLI use the schema before the switch.
use super::applications::ApplicationRecord;
use crate::{StoreError, execution::ledger_fleet_ready};
use patina_contracts::admin::{ApplicationReadiness, ExecutionReadiness};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};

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

pub async fn check(pool: &PgPool) -> Result<ExecutionReadiness, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let mut result = inspect(&mut tx).await?;
    for app in &mut result.applications {
        check_prices(&mut tx, app).await?;
    }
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

async fn check_prices(
    conn: &mut PgConnection,
    app: &mut ApplicationReadiness,
) -> Result<(), StoreError> {
    use crate::{
        accounting::costs::{effective_model_price, has_catalog_price},
        provider::provider_capacity::credential_lookup,
    };
    // Check each allowed override as well as the default. The CLI also reads schema 0150.
    let missing: Vec<(String, i32, String, String)> = query_as(concat!(
        "WITH models AS (
            SELECT DISTINCT r.profile_id,r.revision,coalesce(k.provider,'openai') AS provider,m.model
            FROM application a JOIN application_profile ap ON ap.application_id=a.id
            JOIN profile_revision r ON r.profile_id=ap.profile_id
            LEFT JOIN LATERAL (", credential_lookup!("r.credential_ref"), ") cred ON true
            LEFT JOIN provider_key k ON k.id=cred.provider_key_id
            CROSS JOIN LATERAL unnest(array_append(r.allowed_models,r.settings->>'model')) m(model)
            WHERE a.id=$1 AND r.adapter='patina' AND r.adapter_kind='agent' AND m.model IS NOT NULL
              AND (r.credential_ref IS NULL OR cred.provider_key_id IS NOT NULL)
              AND (a.monthly_budget_usd IS NOT NULL OR to_jsonb(a)->>'root_max_usd' IS NOT NULL
                   OR r.settings#>>'{resourceLimits,maxUsd}' IS NOT NULL)
        )
        SELECT * FROM models m WHERE NOT EXISTS(SELECT 1",
        effective_model_price!("m.provider","m.model","statement_timestamp()"),
        ") ORDER BY profile_id,revision,model"
    )).bind(app.application_id.0).fetch_all(conn).await?;
    for (profile, revision, provider, model) in missing {
        if !has_catalog_price(&provider, &model) {
            app.blockers.push(format!("Profile {profile} revision {revision} allows unpriced API key model {provider}/{model} under a USD limit"));
        }
    }
    Ok(())
}

pub(crate) async fn inspect(conn: &mut PgConnection) -> Result<ExecutionReadiness, StoreError> {
    let fleet_ready = ledger_fleet_ready(conn).await?;
    let mut applications = Vec::new();
    for app in query_as::<_, ApplicationRecord>(
        "SELECT *, to_jsonb(monthly_budget_usd::text) AS budget FROM application ORDER BY name",
    )
    .persistent(false)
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
    crate::ledger::authority::readiness::targets(conn, app.id, &mut problems).await?;
    Ok(problems)
}
