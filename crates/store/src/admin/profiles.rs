use chrono::{DateTime, Utc};
use oi_kit_provider_types::canonical::CanonicalModel;
use patina_contracts::{
    ApplicationId, ProfileId,
    admin::{CostProvider, PublishProfileRevisionRequest, PublishSettings, SubscriptionProvider},
    v1::AdapterKind,
};
use serde::Deserialize;
use serde_json::Value;
use sqlx::{FromRow, PgConnection, PgPool, query, query_as, query_scalar, types::Json};
use uuid::Uuid;

use crate::{StoreError, costs::catalog, profiles::ProfileRevision};

use super::{models, provider_keys};

#[derive(FromRow)]
pub struct AdminProfileRecord {
    pub display_name: String,
    #[sqlx(flatten)]
    pub revision: ProfileRevision,
    pub applications: Json<Vec<ProfileApplicationRecord>>,
}

#[derive(Deserialize)]
pub struct ProfileApplicationRecord {
    pub id: ApplicationId,
    pub name: String,
}

#[derive(FromRow)]
pub struct ProfileRevisionSummaryRecord {
    pub revision: i32,
    pub created_at: DateTime<Utc>,
    pub model: Option<String>,
    pub credential_ref: Option<String>,
    pub allowed_models: Vec<String>,
    pub deadline_ms: Option<i32>,
    pub max_model_calls: Option<i32>,
    pub max_output_tokens: i32,
}

pub enum ListProfileRevisions {
    Found(Vec<ProfileRevisionSummaryRecord>),
    NotFound,
}

const REVISION_HISTORY_LIMIT: i64 = 100;

pub async fn list_profile_revisions(
    pool: &PgPool,
    profile_id: &ProfileId,
) -> Result<ListProfileRevisions, StoreError> {
    let revisions: Vec<ProfileRevisionSummaryRecord> = query_as(
        "SELECT revision, created_at, settings->>'model' AS model, credential_ref, allowed_models,
                deadline_ms, max_model_calls, max_output_tokens
         FROM profile_revision
         WHERE profile_id = $1
         ORDER BY revision DESC
         LIMIT $2",
    )
    .bind(&profile_id.0)
    .bind(REVISION_HISTORY_LIMIT)
    .fetch_all(pool)
    .await?;
    if !revisions.is_empty() {
        return Ok(ListProfileRevisions::Found(revisions));
    }
    let exists: bool = query_scalar("SELECT EXISTS (SELECT 1 FROM profile WHERE id = $1)")
        .bind(&profile_id.0)
        .fetch_one(pool)
        .await?;
    Ok(if exists {
        ListProfileRevisions::Found(revisions)
    } else {
        ListProfileRevisions::NotFound
    })
}

pub async fn list_latest_profile_revisions(
    pool: &PgPool,
) -> Result<Vec<AdminProfileRecord>, StoreError> {
    Ok(query_as(
        "SELECT p.display_name, latest.*,
                COALESCE(granted.applications, '[]'::jsonb) AS applications
         FROM profile p
         JOIN LATERAL (
             SELECT profile_id, revision, adapter_kind::text, adapter, capabilities, settings #- '{resourceLimits,credit}' #- '{harness,anomalies,budget_burn_rate}' AS settings,
                    credential_ref, deadline_ms, max_model_calls, max_output_tokens, created_at, allowed_models
             FROM profile_revision
             WHERE profile_id = p.id
             ORDER BY revision DESC LIMIT 1
         ) latest ON true
         LEFT JOIN (
             SELECT ap.profile_id,
                    jsonb_agg(jsonb_build_object('id', a.id, 'name', a.name)
                              ORDER BY a.name, a.id) AS applications
             FROM application_profile ap
             JOIN application a ON a.id = ap.application_id
             GROUP BY ap.profile_id
         ) granted ON granted.profile_id = p.id
         ORDER BY p.id",
    )
    .fetch_all(pool)
    .await?)
}

pub enum PublishProfileRevision {
    Published(Box<AdminProfileRecord>),
    UndiscoveredDefaultModel,
    UndiscoveredModel(i64),
    UnsupportedEffort { field: String },
    OutputLimitExceeded { model: String, maximum: usize },
    RevisionConflict { latest: Option<i32> },
}

pub async fn publish_profile_revision(
    pool: &PgPool,
    profile_id: &ProfileId,
    input: PublishProfileRevisionRequest,
) -> Result<PublishProfileRevision, StoreError> {
    publish(pool, profile_id, input, false).await
}

/// Publishes a revision that cannot carry the identity and adapter settings,
/// so the latest revision's are kept instead of being dropped.
pub async fn publish_profile_revision_keeping_panel_settings(
    pool: &PgPool,
    profile_id: &ProfileId,
    input: PublishProfileRevisionRequest,
) -> Result<PublishProfileRevision, StoreError> {
    publish(pool, profile_id, input, true).await
}

async fn keep_latest_panel_settings(
    tx: &mut PgConnection,
    profile_id: &ProfileId,
    mut settings: PublishSettings,
) -> Result<Value, StoreError> {
    let previous: Option<Value> = query_scalar(
        "SELECT settings #- '{resourceLimits,credit}' #- '{harness,anomalies,budget_burn_rate}' FROM profile_revision WHERE profile_id = $1
         ORDER BY revision DESC LIMIT 1",
    )
    .bind(&profile_id.0)
    .fetch_optional(tx)
    .await?;
    if let Some(previous) = previous {
        settings.keep_panel_settings(serde_json::from_value(previous)?);
    }
    Ok(serde_json::to_value(&settings)?)
}

async fn publish(
    pool: &PgPool,
    profile_id: &ProfileId,
    input: PublishProfileRevisionRequest,
    keep_panel_settings: bool,
) -> Result<PublishProfileRevision, StoreError> {
    let settings = serde_json::to_value(&input.settings)?;
    let default_effort = settings.get("effort").and_then(Value::as_str);
    if let Some(rejection) = check_catalog_limits(pool, &input, default_effort).await? {
        return Ok(rejection);
    }
    let capabilities = serde_json::to_value(&input.capabilities)?;
    let kind = match input.adapter_kind {
        AdapterKind::Agent => "agent",
        AdapterKind::Model => "model",
    };

    let mut tx = pool.begin().await?;
    if let Some(name) = input
        .credential_ref
        .as_deref()
        .and_then(|value| value.strip_prefix("apikey:"))
    {
        let missing: Option<i64> = query_scalar(
            "WITH key AS MATERIALIZED (
                 SELECT models FROM provider_key
                 WHERE name = $1 AND verified_at IS NOT NULL
                 FOR SHARE
             )
             SELECT candidate.position - 1 FROM key
             CROSS JOIN unnest(ARRAY[$3::text] || $2::text[]) WITH ORDINALITY AS candidate(model, position)
             WHERE candidate.model IS NOT NULL
               AND NOT key.models @> jsonb_build_array(jsonb_build_object('id', candidate.model))
             ORDER BY candidate.position LIMIT 1",
        )
        .bind(name)
        .bind(&input.allowed_models)
        .bind(settings.get("model").and_then(serde_json::Value::as_str))
        .fetch_optional(&mut *tx)
        .await?;
        match missing {
            Some(0) => return Ok(PublishProfileRevision::UndiscoveredDefaultModel),
            Some(index) => return Ok(PublishProfileRevision::UndiscoveredModel(index - 1)),
            None => {}
        }
    }
    if let ProfileClaim::Stale { latest } = claim_profile(
        &mut tx,
        profile_id,
        &input.display_name,
        input.expected_revision,
    )
    .await?
    {
        return Ok(PublishProfileRevision::RevisionConflict { latest });
    }
    let settings = if keep_panel_settings {
        keep_latest_panel_settings(&mut tx, profile_id, input.settings).await?
    } else {
        settings
    };

    let revision = query_as(
        "INSERT INTO profile_revision (
             profile_id, revision, adapter_kind, adapter, capabilities, settings,
             credential_ref, deadline_ms, max_model_calls, max_output_tokens, allowed_models
         )
         VALUES (
             $1,
             COALESCE((SELECT revision FROM profile_revision WHERE profile_id = $1
                       ORDER BY revision DESC LIMIT 1), 0) + 1,
             $2::text::adapter_kind, $3, $4, $5, $6, $7, $8, $9, $10
         )
         RETURNING profile_id, revision, adapter_kind::text, adapter, capabilities, settings,
                   credential_ref, deadline_ms, max_model_calls, max_output_tokens, created_at, allowed_models",
    )
    .bind(&profile_id.0)
    .bind(kind)
    .bind(input.adapter)
    .bind(capabilities)
    .bind(settings)
    .bind(input.credential_ref)
    .bind(input.limits.deadline_ms)
    .bind(input.limits.max_model_calls)
    .bind(input.limits.max_output_tokens)
    .bind(input.allowed_models)
    .fetch_one(&mut *tx)
    .await?;
    let applications = granted_applications(&mut tx, profile_id).await?;
    tx.commit().await?;

    Ok(PublishProfileRevision::Published(Box::new(
        AdminProfileRecord {
            display_name: input.display_name,
            revision,
            applications: Json(applications),
        },
    )))
}

enum ProfileClaim {
    Held,
    Stale { latest: Option<i32> },
}

/// Takes the profile row lock and checks `expected` against the latest revision under it,
/// so the check and the revision insert that follows cannot interleave with another publish.
async fn claim_profile(
    tx: &mut PgConnection,
    profile_id: &ProfileId,
    display_name: &str,
    expected: Option<i32>,
) -> Result<ProfileClaim, StoreError> {
    match expected {
        Some(0) => {
            let created = query(
                "INSERT INTO profile (id, display_name) VALUES ($1, $2)
                 ON CONFLICT (id) DO NOTHING",
            )
            .bind(&profile_id.0)
            .bind(display_name)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if created == 0 {
                return Ok(ProfileClaim::Stale {
                    latest: latest_revision(tx, profile_id).await?,
                });
            }
        }
        Some(expected) => {
            let locked = query("SELECT 1 FROM profile WHERE id = $1 FOR UPDATE")
                .bind(&profile_id.0)
                .fetch_optional(&mut *tx)
                .await?;
            let latest = latest_revision(tx, profile_id).await?;
            if locked.is_none() || latest != Some(expected) {
                return Ok(ProfileClaim::Stale { latest });
            }
            query("UPDATE profile SET display_name = $2 WHERE id = $1")
                .bind(&profile_id.0)
                .bind(display_name)
                .execute(&mut *tx)
                .await?;
        }
        None => {
            query(
                "INSERT INTO profile (id, display_name) VALUES ($1, $2)
                 ON CONFLICT (id) DO UPDATE SET display_name = EXCLUDED.display_name",
            )
            .bind(&profile_id.0)
            .bind(display_name)
            .execute(&mut *tx)
            .await?;
        }
    }
    Ok(ProfileClaim::Held)
}

async fn latest_revision(
    connection: &mut PgConnection,
    profile_id: &ProfileId,
) -> Result<Option<i32>, StoreError> {
    Ok(
        query_scalar("SELECT max(revision) FROM profile_revision WHERE profile_id = $1")
            .bind(&profile_id.0)
            .fetch_one(connection)
            .await?,
    )
}

async fn granted_applications(
    connection: &mut PgConnection,
    profile_id: &ProfileId,
) -> Result<Vec<ProfileApplicationRecord>, StoreError> {
    let rows: Vec<(Uuid, String)> = query_as(
        "SELECT a.id, a.name
         FROM application_profile ap
         JOIN application a ON a.id = ap.application_id
         WHERE ap.profile_id = $1
         ORDER BY a.name, a.id",
    )
    .bind(&profile_id.0)
    .fetch_all(connection)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(id, name)| ProfileApplicationRecord {
            id: ApplicationId(id),
            name,
        })
        .collect())
}

async fn check_catalog_limits(
    pool: &PgPool,
    input: &PublishProfileRevisionRequest,
    default_effort: Option<&str>,
) -> Result<Option<PublishProfileRevision>, StoreError> {
    let reference = input.credential_ref.as_deref();
    let provider =
        if let Some(name) = reference.and_then(|reference| reference.strip_prefix("apikey:")) {
            provider_keys::provider(pool, name)
                .await?
                .as_deref()
                .and_then(models::key_provider)
        } else {
            reference
                .and_then(SubscriptionProvider::parse_credential_ref)
                .map(|(provider, _)| models::subscription_provider(provider))
        };
    let requested_limit = usize::try_from(input.limits.max_output_tokens).unwrap_or_default();
    for model in input
        .settings
        .model()
        .into_iter()
        .chain(input.allowed_models.iter().map(String::as_str))
    {
        let Some(entry) = profile_model(provider, model) else {
            continue;
        };
        if let Some(maximum) = entry.limit.output.filter(|&limit| limit > 0)
            && requested_limit > maximum
        {
            return Ok(Some(PublishProfileRevision::OutputLimitExceeded {
                model: model.to_owned(),
                maximum,
            }));
        }
        let Some(supported) = catalog::reasoning_efforts(entry) else {
            continue;
        };
        let per_model = input
            .settings
            .reasoning_efforts_by_model
            .as_ref()
            .and_then(|by_model| by_model.get(model));
        if let Some(requested) = per_model.or(input.settings.allowed_reasoning_efforts.as_ref())
            && let Some(index) = requested
                .iter()
                .position(|effort| !supported.contains(effort))
        {
            let field = if per_model.is_some() {
                format!("settings.reasoningEffortsByModel.{model}.{index}")
            } else {
                format!("settings.allowedReasoningEfforts.{index}")
            };
            return Ok(Some(PublishProfileRevision::UnsupportedEffort { field }));
        }
        if let Some(default_effort) = default_effort
            && !supported
                .iter()
                .any(|effort| effort.as_str() == default_effort)
        {
            return Ok(Some(PublishProfileRevision::UnsupportedEffort {
                field: "settings.effort".to_owned(),
            }));
        }
    }
    Ok(None)
}

fn profile_model(provider: Option<CostProvider>, model: &str) -> Option<&'static CanonicalModel> {
    if let Some(provider) = provider {
        return catalog::lookup(models::model_provider(provider, model), model)
            .map(|(entry, _)| entry);
    }
    let mut entries = catalog::PROVIDERS
        .into_iter()
        .filter_map(|provider| catalog::lookup(provider, model));
    let (entry, _) = entries.next()?;
    entries.next().is_none().then_some(entry)
}
