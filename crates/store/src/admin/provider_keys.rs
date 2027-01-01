use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{FromRow, PgPool, query, query_as, query_scalar, types::Json};
use uuid::Uuid;

use crate::{
    StoreError,
    access::models::merge_reported_windows,
    provider::provider_capacity::{Credential, create_default_scope},
};

#[derive(FromRow)]
pub struct ProviderKeyRecord {
    pub id: Uuid,
    pub name: String,
    pub provider: String,
    pub base_url: Option<String>,
    pub context_windows: Value,
    pub hint: String,
    pub verified_at: Option<DateTime<Utc>>,
    pub checked_at: Option<DateTime<Utc>>,
    pub rejected_at: Option<DateTime<Utc>>,
    pub check_requested_at: Option<DateTime<Utc>>,
    pub models: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
    #[sqlx(default)]
    pub last_used_at: Option<DateTime<Utc>>,
}

#[derive(FromRow)]
pub struct ProviderKeyTarget {
    pub provider: String,
    pub base_url: Option<String>,
}

macro_rules! columns {
    () => {
        "id, name, provider, base_url, context_windows, hint, verified_at, checked_at, rejected_at,
         check_requested_at, models, created_at, updated_at, revoked_at"
    };
}

/// Appends each key's latest model call. The lateral subquery reads one row from
/// `operator_model_call_credential_period_idx` per key.
macro_rules! with_last_used {
    ($source:expr) => {
        concat!(
            "WITH k AS (",
            $source,
            ") SELECT k.*, u.started_at AS last_used_at FROM k
             LEFT JOIN LATERAL (
                 SELECT c.started_at FROM operator_model_call c
                 WHERE c.credential_id = k.id ORDER BY c.started_at DESC LIMIT 1
             ) u ON true"
        )
    };
}

pub struct VerifiedSecret<'a> {
    pub sealed: Vec<u8>,
    pub key_id: &'a str,
    pub hint: String,
    pub models: Value,
}

pub enum CreateProviderKey {
    Created(Box<ProviderKeyRecord>),
    NameTaken,
}

pub async fn list(pool: &PgPool) -> Result<Vec<ProviderKeyRecord>, StoreError> {
    Ok(query_as(concat!(
        with_last_used!(concat!("SELECT ", columns!(), " FROM provider_key")),
        " ORDER BY k.created_at, k.id"
    ))
    .fetch_all(pool)
    .await?)
}

pub async fn target(pool: &PgPool, name: &str) -> Result<Option<ProviderKeyTarget>, StoreError> {
    Ok(
        query_as("SELECT provider, base_url FROM provider_key WHERE name = $1")
            .bind(name)
            .fetch_optional(pool)
            .await?,
    )
}

pub async fn create(
    pool: &PgPool,
    name: &str,
    provider: &str,
    base_url: Option<&str>,
    secret: VerifiedSecret<'_>,
) -> Result<CreateProviderKey, StoreError> {
    let mut tx = pool.begin().await?;
    let record: Option<ProviderKeyRecord> = query_as(concat!(
        "INSERT INTO provider_key (name, provider, base_url, sealed_secret, key_id, hint, models,
                                  models_refreshed_at, verified_at, checked_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7,
                 CASE WHEN $7 <> '[]'::jsonb THEN statement_timestamp() END,
                 statement_timestamp(), statement_timestamp(), statement_timestamp())
         ON CONFLICT (name) DO NOTHING RETURNING ",
        columns!()
    ))
    .bind(name)
    .bind(provider)
    .bind(base_url)
    .bind(secret.sealed)
    .bind(secret.key_id)
    .bind(secret.hint)
    .bind(secret.models)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(record) = record else {
        return Ok(CreateProviderKey::NameTaken);
    };
    create_default_scope(
        &mut tx,
        Credential {
            provider_key_id: Some(record.id),
            subscription_account_id: None,
        },
    )
    .await?;
    tx.commit().await?;
    Ok(CreateProviderKey::Created(Box::new(record)))
}

pub async fn replace(
    pool: &PgPool,
    name: &str,
    secret: VerifiedSecret<'_>,
) -> Result<Option<ProviderKeyRecord>, StoreError> {
    let mut tx = pool.begin().await?;
    let existing: Option<(String, Value)> =
        query_as("SELECT provider, models FROM provider_key WHERE name = $1 FOR UPDATE")
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((provider, existing_models)) = existing else {
        return Ok(None);
    };
    let models = merge_reported_windows(&provider, &existing_models, secret.models);
    let record = query_as(with_last_used!(concat!(
        "UPDATE provider_key
         SET sealed_secret = $2, key_id = $3, hint = $4, models = $5, revoked_at = NULL,
             models_refreshed_at = CASE WHEN $5 <> '[]'::jsonb THEN statement_timestamp() END,
             verified_at = statement_timestamp(), checked_at = statement_timestamp(),
             rejected_at = NULL, check_requested_at = NULL,
             keeper_lease = NULL, keeper_until = NULL, updated_at = statement_timestamp()
         WHERE name = $1 RETURNING ",
        columns!()
    )))
    .bind(name)
    .bind(secret.sealed)
    .bind(secret.key_id)
    .bind(secret.hint)
    .bind(models)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(record)
}

pub async fn set_context_windows(
    pool: &PgPool,
    name: &str,
    context_windows: &BTreeMap<String, usize>,
) -> Result<Option<ProviderKeyRecord>, StoreError> {
    Ok(query_as(with_last_used!(concat!(
        "UPDATE provider_key
         SET context_windows = $2, updated_at = statement_timestamp()
         WHERE name = $1 RETURNING ",
        columns!()
    )))
    .bind(name)
    .bind(Json(context_windows))
    .fetch_optional(pool)
    .await?)
}

pub async fn revoke(pool: &PgPool, name: &str) -> Result<(), StoreError> {
    query(
        "UPDATE provider_key
         SET sealed_secret = NULL, key_id = NULL,
             check_requested_at = NULL, keeper_lease = NULL, keeper_until = NULL,
             revoked_at = statement_timestamp(), updated_at = statement_timestamp()
         WHERE name = $1 AND revoked_at IS NULL",
    )
    .bind(name)
    .execute(pool)
    .await?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub enum RequestCheck {
    Requested,
    NotFound,
}

pub async fn request_check(pool: &PgPool, name: &str) -> Result<RequestCheck, StoreError> {
    let requested: Option<bool> = query_scalar(
        "UPDATE provider_key
         SET check_requested_at = coalesce(check_requested_at, clock_timestamp())
         WHERE name = $1 AND revoked_at IS NULL RETURNING true",
    )
    .bind(name)
    .fetch_optional(pool)
    .await?;
    Ok(if requested.is_some() {
        RequestCheck::Requested
    } else {
        RequestCheck::NotFound
    })
}
