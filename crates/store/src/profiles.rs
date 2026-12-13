use std::collections::HashMap;

use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, ProfileId,
    v1::{ProfileState, codex_requires_shell},
};
use serde_json::Value;
use sqlx::{FromRow, PgPool, query_as};

use crate::StoreError;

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
    pub deadline_ms: i32,
    pub max_output_tokens: i32,
    pub created_at: DateTime<Utc>,
    pub allowed_models: Vec<String>,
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
                    credential_ref, deadline_ms, max_output_tokens, created_at, allowed_models
             FROM profile_revision
             WHERE profile_id = p.id AND adapter <> 'openai-responses'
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
        .filter_map(|profile| {
            let revision = &profile.revision;
            let (requires_shell, credential_supported) = match revision.adapter.as_str() {
                crate::execution::ADAPTER => (
                    false,
                    revision.adapter_kind == "agent"
                        && revision
                            .credential_ref
                            .as_deref()
                            .is_some_and(|r| r.starts_with("apikey:")),
                ),
                "codex" => (
                    codex_requires_shell(&revision.settings)?,
                    revision
                        .credential_ref
                        .as_deref()
                        .is_some_and(known_codex_credential),
                ),
                _ if revision
                    .settings
                    .as_object()
                    .is_some_and(serde_json::Map::is_empty) =>
                {
                    (false, revision.credential_ref.is_none())
                }
                _ => return None,
            };
            Some(serde_json::json!({
                "id": profile.id,
                "revision": revision.revision,
                "adapter": revision.adapter,
                "requires_shell": requires_shell,
                "credential_supported": credential_supported,
                "credential_ref": revision.credential_ref,
            }))
        })
        .collect();
    if requirements.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, bool, bool)> = query_as(
        "SELECT req.id, COALESCE(bool_or(CASE WHEN dispatch.profile_id IS NULL THEN
              req.credential_supported
              AND worker.adapters -> req.adapter -> (CASE WHEN req.credential_ref LIKE 'chatgpt:%'
                    OR req.credential_ref LIKE 'antigravity:%'
                    OR req.credential_ref LIKE 'claude:%'
                    THEN 'subscriptionsResolved' ELSE 'credentialResolved' END) = 'true'::jsonb
              AND (req.adapter <> 'codex' OR NOT ((worker.adapters -> req.adapter) ? 'dispatch'))
              AND (req.adapter <> 'patina' OR EXISTS (
                SELECT FROM provider_key key
                WHERE 'apikey:' || key.name = req.credential_ref AND key.revoked_at IS NULL
                  AND key.key_id = worker.adapters -> req.adapter ->> 'providerKeyId'
              ))
          ELSE req.adapter IN ('codex', 'openai-responses') AND NOT req.requires_shell
              AND EXISTS (SELECT 1 FROM runner_host WHERE id = worker.capacity_host)
              AND worker.adapters -> req.adapter -> 'credentialResolved' = 'true'::jsonb
              AND worker.adapters -> req.adapter -> 'dispatch' ->> 'credentialRef' = req.credential_ref
              AND qualified_dispatch_credential(dispatch.*, pinned.*, credential.*, worker.*)
          END), false), count(worker.instance_id) > 0
          FROM jsonb_to_recordset($2::jsonb) AS req(id text, revision int, adapter text,
              requires_shell bool, credential_supported bool, credential_ref text)
          JOIN application_profile ap ON ap.application_id = $1::uuid AND ap.profile_id = req.id
          LEFT JOIN dispatch_profile dispatch ON (dispatch.profile_id, dispatch.revision) = (req.id, req.revision)
          LEFT JOIN profile_revision pinned ON (pinned.profile_id, pinned.revision) = (dispatch.profile_id, dispatch.revision)
          LEFT JOIN worker_registration worker ON worker.expires_at > statement_timestamp() AND NOT worker.draining
              AND jsonb_typeof(worker.adapters -> req.adapter) = 'object'
              AND (NOT req.requires_shell OR worker.adapters -> req.adapter -> 'shellAllowed' = 'true'::jsonb)
          LEFT JOIN dispatch_credential credential ON credential.account_scope = dispatch.account_scope
              AND credential.credential_ref = req.credential_ref
              AND credential.generation = worker.adapters -> req.adapter -> 'dispatch' ->> 'generation'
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

fn known_codex_credential(credential: &str) -> bool {
    fn valid_name(name: &str) -> bool {
        (1..=63).contains(&name.len())
            && !name.starts_with('-')
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    }
    credential
        .strip_prefix("apikey:")
        .or_else(|| credential.strip_prefix("chatgpt:"))
        .is_some_and(valid_name)
        || credential
            .strip_prefix("env:")
            .is_some_and(|name| valid_name(&name.to_lowercase().replace('_', "-")))
}
