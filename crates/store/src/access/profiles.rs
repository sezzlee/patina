use std::collections::HashMap;

use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, ProfileId, v1::ProfileState};
use serde_json::Value;
use sqlx::{FromRow, PgPool, query_as};

use crate::StoreError;

pub const ADAPTER: &str = "patina";
pub const MIN_OUTPUT_TOKENS: i32 = 16;

#[must_use]
pub fn effective_model<'a>(
    settings: &'a Value,
    model_override: Option<&'a str>,
) -> Option<&'a str> {
    model_override.or_else(|| settings.get("model").and_then(Value::as_str))
}

#[must_use]
pub fn allows_reasoning_effort(
    settings: &Value,
    model: Option<&str>,
    requested: Option<&str>,
) -> bool {
    let per_model = model
        .and_then(|model| settings.get("reasoningEffortsByModel")?.get(model))
        .and_then(Value::as_array);
    let effort = requested.or_else(|| {
        per_model?;
        settings.get("effort").and_then(Value::as_str)
    });
    effort.is_none_or(|effort| {
        per_model
            .or_else(|| {
                settings
                    .get("allowedReasoningEfforts")
                    .and_then(Value::as_array)
            })
            .is_some_and(|allowed| allowed.iter().any(|value| value.as_str() == Some(effort)))
    })
}

#[derive(Debug, FromRow)]
pub struct ProfileRevision {
    #[sqlx(try_from = "String")]
    pub profile_id: ProfileId,
    pub revision: i32,
    pub adapter_kind: String,
    pub adapter: String,
    pub capabilities: Value,
    pub settings: Value,
    pub credential_ref: Option<String>,
    pub deadline_ms: Option<i32>,
    pub max_model_calls: Option<i32>,
    pub max_output_tokens: i32,
    pub created_at: DateTime<Utc>,
    pub allowed_models: Vec<String>,
}

#[must_use]
pub fn uses_chatgpt(credential: Option<&str>) -> bool {
    credential.is_some_and(|reference| reference.starts_with("chatgpt:"))
}

impl ProfileRevision {
    #[must_use]
    pub fn supports_output_limit(
        &self,
        requested: Option<patina_contracts::v1::PositiveInt>,
    ) -> bool {
        let Some(limit) = requested else { return true };
        let tokens = i32::try_from(limit.get()).unwrap_or(i32::MAX);
        !uses_chatgpt(self.credential_ref.as_deref())
            && (self.adapter != ADAPTER
                || tokens >= MIN_OUTPUT_TOKENS
                || tokens >= self.max_output_tokens)
    }

    #[must_use]
    pub fn supports_structured_output(&self) -> bool {
        self.capabilities["structuredOutput"] == true
    }
}

#[derive(Debug, FromRow)]
pub struct AllowedProfile {
    #[sqlx(try_from = "String")]
    pub id: ProfileId,
    pub display_name: String,
    #[sqlx(flatten)]
    pub revision: ProfileRevision,
}

pub async fn list_allowed_profiles(
    pool: &PgPool,
    application_id: ApplicationId,
) -> Result<Vec<AllowedProfile>, StoreError> {
    Ok(query_as(
        "SELECT p.id, p.display_name, pr.*
         FROM application_profile ap
         JOIN profile p ON p.id = ap.profile_id
         JOIN LATERAL (
             SELECT profile_id, revision, adapter_kind::text, adapter, capabilities, settings,
                    credential_ref, deadline_ms, max_model_calls, max_output_tokens, created_at, allowed_models
             FROM profile_revision
             WHERE profile_id = p.id AND adapter = 'patina' AND adapter_kind = 'agent'
             ORDER BY revision DESC LIMIT 1
         ) pr ON true
         WHERE ap.application_id = $1::uuid ORDER BY p.id",
    )
    .bind(application_id.0)
    .fetch_all(pool)
    .await?)
}

pub async fn list_profile_worker_states(
    pool: &PgPool,
    application_id: ApplicationId,
    profiles: &[AllowedProfile],
) -> Result<HashMap<ProfileId, ProfileState>, StoreError> {
    let requirements: Vec<_> = profiles
        .iter()
        .map(|profile| {
            serde_json::json!({
                "id": profile.id,
                "credential_ref": profile.revision.credential_ref,
            })
        })
        .collect();
    if requirements.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, bool, bool)> = query_as(
        "SELECT req.id, COALESCE(bool_or(
              (worker.adapters -> 'patina' -> 'credentialResolved' = 'true'::jsonb
                AND key.key_id = worker.adapters -> 'patina' ->> 'providerKeyId')
              OR (worker.adapters -> 'patina' -> 'subscriptionsResolved' = 'true'::jsonb
                AND account.id IS NOT NULL)), false), count(worker.instance_id) > 0
          FROM jsonb_to_recordset($2::jsonb) AS req(id text, credential_ref text)
          JOIN application_profile ap ON ap.application_id = $1::uuid AND ap.profile_id = req.id
          LEFT JOIN provider_key key ON 'apikey:' || key.name = req.credential_ref AND key.revoked_at IS NULL
          LEFT JOIN subscription_account account ON account.provider || ':' || account.name = req.credential_ref
              AND account.status = 'active' AND account.revoked_at IS NULL
          LEFT JOIN worker_registration worker ON worker.expires_at > statement_timestamp() AND NOT worker.draining
              AND jsonb_typeof(worker.adapters -> 'patina') = 'object'
          GROUP BY req.id"
    ).bind(application_id.0).bind(Value::Array(requirements)).fetch_all(pool).await?;
    Ok(rows
        .into_iter()
        .map(|(id, healthy, worker_present)| {
            let state = if healthy {
                ProfileState::Healthy
            } else if worker_present {
                ProfileState::AuthRequired
            } else {
                ProfileState::Configured
            };
            (ProfileId(id), state)
        })
        .collect())
}

/// Historical profile revisions are immutable. Ignore their retired funding field on read.
pub(crate) fn resource_limits(
    settings: &serde_json::Value,
) -> serde_json::Result<patina_contracts::v1::ResourceLimits> {
    let mut limits = settings["resourceLimits"].clone();
    if let Some(obj) = limits.as_object_mut() {
        obj.remove("credit");
    }
    serde_json::from_value::<Option<_>>(limits).map(Option::unwrap_or_default)
}
