use chrono::{DateTime, Utc};
use patina_contracts::admin::{CapacityCredentialKind, CapacityScopeSettings};
use sqlx::{FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    provider::provider_capacity::{
        Credential, effective_cooldown, live_permits, lock_credential_mapping, lock_scopes,
    },
};

#[derive(FromRow)]
pub struct CredentialRecord {
    #[sqlx(try_from = "String")]
    pub kind: CapacityCredentialKind,
    pub name: String,
    pub scope_id: Option<Uuid>,
    pub shared_scope_id: Option<Uuid>,
}

#[derive(FromRow)]
pub struct ScopeRecord {
    pub id: Uuid,
    pub max_concurrent: Option<i32>,
    pub live_permits: i64,
    pub cooldown_until: Option<DateTime<Utc>>,
    pub cooldown_reason: Option<String>,
    pub cooling: bool,
    pub credit_exhausted: bool,
    pub is_shared: bool,
}

pub struct CapacitySnapshot {
    pub credentials: Vec<CredentialRecord>,
    pub scopes: Vec<ScopeRecord>,
}

pub async fn list(pool: &PgPool) -> Result<CapacitySnapshot, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await?;
    let credentials = query_as(
        "SELECT kind, name, scope_id, shared_scope_id FROM (
             SELECT 'apikey'::text AS kind, k.name, m.scope_id, m.shared_scope_id
             FROM provider_key k LEFT JOIN provider_credential_limit m ON m.provider_key_id = k.id
             UNION ALL
             SELECT s.provider AS kind, s.name, m.scope_id, m.shared_scope_id
             FROM subscription_account s
             LEFT JOIN provider_credential_limit m ON m.subscription_account_id = s.id
         ) credentials
         ORDER BY kind <> 'apikey', kind, name",
    )
    .fetch_all(&mut *tx)
    .await?;
    let scopes = query_as(concat!(
        "SELECT id, max_concurrent, credit_exhausted_at IS NOT NULL AS credit_exhausted, ",
        effective_cooldown!(),
        " AS cooldown_until,
         CASE WHEN subscription_window_until > COALESCE(cooldown_until, '-infinity')
              THEN 'subscription_window' ELSE cooldown_reason END AS cooldown_reason, (",
        live_permits!(),
        ") AS live_permits,
         COALESCE(",
        effective_cooldown!(),
        " > statement_timestamp(), false) AS cooling,
         NOT EXISTS (SELECT FROM provider_credential_limit WHERE scope_id = lim.id) AS is_shared
         FROM provider_limit_scope lim",
    ))
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(CapacitySnapshot {
        credentials,
        scopes,
    })
}

pub enum SetCredentialCapacity {
    Updated,
    CredentialNotFound,
    ScopeNotFound,
    ScopeIsCredentialOwned,
    LivePermits,
    CapacityChanged,
}

pub async fn set_credential(
    pool: &PgPool,
    kind: CapacityCredentialKind,
    name: &str,
    max_concurrent: Option<i32>,
    shared_scope_id: Option<Uuid>,
    clear_credit_exhaustion: bool,
) -> Result<SetCredentialCapacity, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
        .await?;
    let credential = if let Some(provider) = kind.subscription_provider() {
        let Some(id) = query_scalar(
            "SELECT id FROM subscription_account WHERE provider = $1 AND name = $2 FOR NO KEY UPDATE",
        )
        .bind(provider.as_str())
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?
        else {
            return Ok(SetCredentialCapacity::CredentialNotFound);
        };
        Credential {
            provider_key_id: None,
            subscription_account_id: Some(id),
        }
    } else {
        let Some(id) =
            query_scalar("SELECT id FROM provider_key WHERE name = $1 FOR NO KEY UPDATE")
                .bind(name)
                .fetch_optional(&mut *tx)
                .await?
        else {
            return Ok(SetCredentialCapacity::CredentialNotFound);
        };
        Credential {
            provider_key_id: Some(id),
            subscription_account_id: None,
        }
    };
    let (own, current_shared) = lock_credential_mapping(&mut tx, credential).await?;
    let scopes: Vec<_> = std::iter::once(own)
        .chain(current_shared)
        .chain(shared_scope_id)
        .collect();
    lock_scopes(&mut tx, &scopes).await?;

    if clear_credit_exhaustion {
        // A stale recovery form must never replace another operator's settings.
        if current_shared != shared_scope_id || query(
            "UPDATE provider_limit_scope SET credit_exhausted_at=NULL, updated_at=clock_timestamp()
             WHERE id=$1 AND max_concurrent IS NOT DISTINCT FROM $2"
        ).bind(own).bind(max_concurrent).execute(&mut *tx).await?.rows_affected() != 1 {
            return Ok(SetCredentialCapacity::CapacityChanged);
        }
        tx.commit().await?;
        return Ok(SetCredentialCapacity::Updated);
    }
    if let Some(shared) = shared_scope_id {
        let is_shared = query_scalar::<_, bool>(
            "SELECT NOT EXISTS (SELECT FROM provider_credential_limit WHERE scope_id = $1)
             FROM provider_limit_scope WHERE id = $1",
        )
        .bind(shared)
        .fetch_optional(&mut *tx)
        .await?;
        match is_shared {
            None => return Ok(SetCredentialCapacity::ScopeNotFound),
            Some(false) => return Ok(SetCredentialCapacity::ScopeIsCredentialOwned),
            Some(true) => {}
        }
    }
    if current_shared != shared_scope_id {
        let live: i64 = query_scalar(concat!(
            "SELECT (",
            live_permits!(),
            ") FROM provider_limit_scope lim WHERE id = $1",
        ))
        .bind(own)
        .fetch_one(&mut *tx)
        .await?;
        if live > 0 {
            return Ok(SetCredentialCapacity::LivePermits);
        }
        query("UPDATE provider_credential_limit SET shared_scope_id = $2 WHERE scope_id = $1")
            .bind(own)
            .bind(shared_scope_id)
            .execute(&mut *tx)
            .await?;
    }
    query(
        "UPDATE provider_limit_scope SET max_concurrent = $2, updated_at = clock_timestamp()
         WHERE id = $1",
    )
    .bind(own)
    .bind(max_concurrent)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(SetCredentialCapacity::Updated)
}

pub async fn create_scope(
    pool: &PgPool,
    max_concurrent: Option<i32>,
) -> Result<CapacityScopeSettings, StoreError> {
    let id =
        query_scalar("INSERT INTO provider_limit_scope (max_concurrent) VALUES ($1) RETURNING id")
            .bind(max_concurrent)
            .fetch_one(pool)
            .await?;
    Ok(CapacityScopeSettings { id, max_concurrent })
}

pub async fn set_scope(
    pool: &PgPool,
    id: Uuid,
    max_concurrent: Option<i32>,
) -> Result<Option<CapacityScopeSettings>, StoreError> {
    let updated = query_scalar(
        "UPDATE provider_limit_scope SET max_concurrent = $2, updated_at = clock_timestamp()
         WHERE id = $1 AND NOT EXISTS (SELECT FROM provider_credential_limit WHERE scope_id = $1)
         RETURNING id",
    )
    .bind(id)
    .bind(max_concurrent)
    .fetch_optional(pool)
    .await?;
    Ok(updated.map(|id| CapacityScopeSettings { id, max_concurrent }))
}
