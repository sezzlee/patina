use patina_contracts::ApplicationId;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, query, query_as, query_scalar};

use super::{CatalogRules, catalog};
use crate::StoreError;

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(tag = "mode", rename_all = "camelCase", deny_unknown_fields)]
pub enum CatalogPolicy {
    Static,
    PerUser { rules: CatalogRules },
}

#[derive(Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateCatalogPolicy {
    pub expected_revision: String,
    pub policy: CatalogPolicy,
}

#[derive(Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub enum CatalogFleet {
    Ready,
    NoWorkers,
    Incompatible,
    Draining,
}

#[derive(Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct GatewayCatalogSettings {
    pub revision: String,
    pub policy: CatalogPolicy,
    pub fleet: CatalogFleet,
    /// Worker support for per-user catalogs in workflows.
    pub workflow_fleet: CatalogFleet,
    /// Per-user runs among the latest 100 retained runs for the application.
    pub recent_runs: i64,
    pub recent_failed: i64,
    pub recent_waiting: i64,
    pub recent_attention: i64,
}

pub enum CatalogOutcome {
    Found(GatewayCatalogSettings),
    Missing,
    Invalid,
    Conflict,
    DrainRequired,
}

fn revision(generation: i64, rules: Option<&Value>) -> Result<String, StoreError> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(&(
        generation, rules,
    ))?)))
}

fn valid(rules: &CatalogRules) -> bool {
    rules.deny.len() + rules.read.len() + rules.write.len() <= 384
        && rules
            .deny
            .iter()
            .chain(&rules.read)
            .chain(&rules.write)
            .all(|m| {
                let (super::CatalogMatcher::Exact(s) | super::CatalogMatcher::Prefix(s)) = m;
                !s.contains(['\r', '\n'])
            })
        && rules.max_tools.is_none_or(|v| (1..=128).contains(&v))
        && rules.max_bytes.is_none_or(|v| (1..=524_288).contains(&v))
        && rules
            .max_discovery_ms
            .is_none_or(|v| (1..=10_000).contains(&v))
}

fn fleet_status(ready: bool, empty: bool, incompatible: bool) -> CatalogFleet {
    if ready {
        CatalogFleet::Ready
    } else if empty {
        CatalogFleet::NoWorkers
    } else if incompatible {
        CatalogFleet::Incompatible
    } else {
        CatalogFleet::Draining
    }
}

pub async fn settings(
    pool: &PgPool,
    app: ApplicationId,
    update: Option<UpdateCatalogPolicy>,
) -> Result<CatalogOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    if update.is_some() {
        query("SELECT id FROM application WHERE id=$1 FOR UPDATE")
            .bind(app.0)
            .execute(&mut *tx)
            .await?;
    }
    if !catalog::sync_server(&mut tx, app).await? {
        return Ok(CatalogOutcome::Missing);
    }
    let (mut generation, mut rules): (i64, Option<Value>) = query_as(
        "SELECT registration_generation,user_catalog_rules FROM mcp_server_policy WHERE application_id=$1")
        .bind(app.0).fetch_one(&mut *tx).await?;
    if let Some(change) = update {
        if change.expected_revision != revision(generation, rules.as_ref())? {
            return Ok(CatalogOutcome::Conflict);
        }
        let next = match change.policy {
            CatalogPolicy::Static => None,
            CatalogPolicy::PerUser { rules } => {
                let value = serde_json::to_value(&rules)?;
                if !valid(&rules) || CatalogRules::parse(value.clone()).is_none() {
                    return Ok(CatalogOutcome::Invalid);
                }
                Some(value)
            }
        };
        if next.is_some() != rules.is_some() {
            if query_scalar::<_, bool>(
                "SELECT EXISTS (
                    SELECT FROM execution_root WHERE application_id=$1 AND state<>'closed' AND requires_workflow_user_catalog
                    UNION ALL
                    SELECT FROM run r JOIN execution_root e
                      ON (e.application_id,e.id)=(r.application_id,r.execution_root_id)
                    WHERE r.application_id=$1 AND e.state<>'closed'
                      AND (r.gateway_fenced_token IS NOT NULL OR r.user_catalog_digest IS NOT NULL)
                    UNION ALL
                    SELECT FROM workflow w JOIN execution_root e
                      ON (e.application_id,e.id)=(w.application_id,w.execution_root_id)
                    WHERE w.application_id=$1 AND e.state<>'closed' AND w.gateway_fenced_token IS NOT NULL
                )")
                .bind(app.0).fetch_one(&mut *tx).await? {
                return Ok(CatalogOutcome::DrainRequired);
            }
            generation = query_scalar("UPDATE application SET gateway_registration_generation=gateway_registration_generation+1
                WHERE id=$1 RETURNING gateway_registration_generation")
                .bind(app.0).fetch_one(&mut *tx).await?;
        }
        // Derive the returned revision from the same jsonb representation as GET.
        rules = query_scalar(
            "UPDATE mcp_server_policy SET registration_generation=$2,user_catalog_rules=$3
             WHERE application_id=$1 RETURNING user_catalog_rules",
        )
        .bind(app.0)
        .bind(generation)
        .bind(next)
        .fetch_one(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    let revision = revision(generation, rules.as_ref())?;
    let policy = match rules {
        None => CatalogPolicy::Static,
        Some(value) => CatalogPolicy::PerUser {
            rules: serde_json::from_value(value)?,
        },
    };
    let (ready, workflow_ready, empty, incompatible, workflow_incompatible) = query_as(
        "SELECT user_catalog_fleet_ready(),workflow_user_catalog_fleet_ready(),count(*)=0,
                count(*) FILTER(WHERE NOT worker_supports_user_catalog(adapters))>0,
                count(*) FILTER(WHERE NOT worker_supports_workflow_user_catalog(adapters))>0
         FROM worker_registration WHERE expires_at>statement_timestamp()",
    )
    .fetch_one(pool)
    .await?;
    let (recent_runs, recent_failed, recent_waiting, recent_attention) = query_as(
        "SELECT count(*),count(*) FILTER(WHERE status='failed'),count(*) FILTER(WHERE status='waiting_mcp_task'),
                count(*) FILTER(WHERE status='needs_attention')
         FROM (SELECT status,user_catalog_digest FROM run WHERE application_id=$1
               ORDER BY created_at DESC,id DESC LIMIT 100) recent WHERE user_catalog_digest IS NOT NULL")
        .bind(app.0).fetch_one(pool).await?;
    Ok(CatalogOutcome::Found(GatewayCatalogSettings {
        revision,
        policy,
        fleet: fleet_status(ready, empty, incompatible),
        workflow_fleet: fleet_status(workflow_ready, empty, workflow_incompatible),
        recent_runs,
        recent_failed,
        recent_waiting,
        recent_attention,
    }))
}
