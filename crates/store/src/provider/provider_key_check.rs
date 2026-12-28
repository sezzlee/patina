use serde_json::Value;
use sqlx::{FromRow, PgPool, query_as, query_scalar};
use uuid::Uuid;

use crate::{StoreError, run::fence::RunFence};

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

#[derive(FromRow)]
pub struct ClaimedKeyCheck {
    pub id: Uuid,
    pub name: String,
    pub provider: String,
    pub sealed_secret: Vec<u8>,
    pub key_id: String,
    pub token: Uuid,
}

pub enum KeyCheckOutcome<'a> {
    /// The provider accepted the key. `models` is left as stored when it is `None`.
    Valid {
        models: Option<&'a Value>,
    },
    Rejected,
    Unavailable,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RecordedKeyCheck {
    Recorded,
    LeaseLost,
}

/// Claims the next due key sealed under `key_id`, the only key the calling worker can open.
pub async fn claim_key_check(
    pool: &PgPool,
    key_id: &str,
) -> Result<Option<ClaimedKeyCheck>, StoreError> {
    Ok(query_as(
        "UPDATE provider_key SET keeper_lease = $1,
                keeper_until = clock_timestamp() + interval '2 minutes'
         WHERE id = (
             SELECT id FROM provider_key
             WHERE revoked_at IS NULL AND sealed_secret IS NOT NULL AND key_id = $2
               AND (keeper_until IS NULL OR keeper_until <= clock_timestamp())
               AND (check_requested_at IS NOT NULL OR checked_at IS NULL
                    OR checked_at <= clock_timestamp() - interval '6 hours')
             ORDER BY check_requested_at NULLS LAST, checked_at NULLS FIRST, id
             LIMIT 1 FOR UPDATE SKIP LOCKED
         )
         RETURNING id, name, provider, sealed_secret, key_id, keeper_lease AS token",
    )
    .bind(Uuid::new_v4())
    .bind(key_id)
    .fetch_optional(pool)
    .await?)
}

pub async fn record_key_check(
    pool: &PgPool,
    claimed: &ClaimedKeyCheck,
    outcome: KeyCheckOutcome<'_>,
) -> Result<RecordedKeyCheck, StoreError> {
    let (accepted, rejected, models) = match outcome {
        KeyCheckOutcome::Valid { models } => (true, false, models),
        KeyCheckOutcome::Rejected => (false, true, None),
        KeyCheckOutcome::Unavailable => (false, false, None),
    };
    let recorded: Option<bool> = query_scalar(
        "UPDATE provider_key
         SET models = coalesce($4, models),
             models_refreshed_at = CASE WHEN $4 IS NOT NULL THEN statement_timestamp() ELSE models_refreshed_at END,
             verified_at = CASE WHEN $2 THEN clock_timestamp() ELSE verified_at END,
             rejected_at = CASE WHEN $2 THEN NULL WHEN $3 THEN clock_timestamp() ELSE rejected_at END,
             checked_at = clock_timestamp(),
             check_requested_at = NULL, keeper_lease = NULL, keeper_until = NULL
         WHERE id = $1 AND keeper_lease = $5 AND keeper_until > clock_timestamp()
           AND revoked_at IS NULL
         RETURNING true",
    )
    .bind(claimed.id)
    .bind(accepted)
    .bind(rejected)
    .bind(models.filter(|list| crate::access::models::complete(list)))
    .bind(claimed.token)
    .fetch_optional(pool)
    .await?;
    Ok(if recorded.is_some() {
        RecordedKeyCheck::Recorded
    } else {
        RecordedKeyCheck::LeaseLost
    })
}

/// Queues a check of the API key the run's attempt used; a run on a subscription changes nothing.
pub async fn request_key_check_for_run(pool: &PgPool, run: RunFence) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE provider_key k
         SET check_requested_at = clock_timestamp()
         FROM attempt a
         WHERE a.run_id = $1 AND a.fence = $2 AND k.id = a.provider_key_id
           AND k.revoked_at IS NULL AND k.check_requested_at IS NULL",
    )
    .bind(run.run_id.0)
    .bind(run.fence)
    .execute(pool)
    .await?;
    Ok(())
}
