use oi_kit_provider_types::canonical::CanonicalModel;
use patina_contracts::{
    ProfileId,
    admin::{CostProvider, PublishProfileRevisionRequest, SubscriptionProvider},
    v1::AdapterKind,
};
use serde_json::Value;
use sqlx::{FromRow, PgPool, query, query_as, query_scalar};

use crate::{StoreError, costs::catalog, profiles::ProfileRevision};

use super::{models, provider_keys};

#[derive(FromRow)]
pub struct AdminProfileRecord {
    pub display_name: String,
    #[sqlx(flatten)]
    pub revision: ProfileRevision,
}

pub async fn list_latest_profile_revisions(
    pool: &PgPool,
) -> Result<Vec<AdminProfileRecord>, StoreError> {
    Ok(query_as(
        "SELECT p.display_name, latest.*
         FROM profile p
         JOIN LATERAL (
             SELECT profile_id, revision, adapter_kind::text, adapter, capabilities, settings,
                    credential_ref, deadline_ms, max_model_calls, max_output_tokens, created_at, allowed_models
             FROM profile_revision
             WHERE profile_id = p.id
             ORDER BY revision DESC LIMIT 1
         ) latest ON true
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
}

pub async fn publish_profile_revision(
    pool: &PgPool,
    profile_id: &ProfileId,
    input: PublishProfileRevisionRequest,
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
    // The upsert holds the profile row lock. The next statement sees any competing publish.
    query(
        "INSERT INTO profile (id, display_name) VALUES ($1, $2)
         ON CONFLICT (id) DO UPDATE SET display_name = EXCLUDED.display_name",
    )
    .bind(&profile_id.0)
    .bind(&input.display_name)
    .execute(&mut *tx)
    .await?;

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
    tx.commit().await?;

    Ok(PublishProfileRevision::Published(Box::new(
        AdminProfileRecord {
            display_name: input.display_name,
            revision,
        },
    )))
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
