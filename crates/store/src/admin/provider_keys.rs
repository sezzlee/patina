use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    provider_capacity::{Credential, create_default_scope},
};

#[derive(FromRow)]
pub struct ProviderKeyRecord {
    pub id: Uuid,
    pub name: String,
    pub provider: String,
    pub hint: String,
    pub verified_at: Option<DateTime<Utc>>,
    pub models: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
}

macro_rules! columns {
    () => {
        "id, name, provider, hint, verified_at, models, created_at, updated_at, revoked_at"
    };
}

pub struct VerifiedSecret<'a> {
    pub sealed: Vec<u8>,
    pub key_id: &'a str,
    pub hint: String,
    pub models: Value,
}

pub enum CreateProviderKey {
    Created(ProviderKeyRecord),
    NameTaken,
}

pub async fn list(pool: &PgPool) -> Result<Vec<ProviderKeyRecord>, StoreError> {
    Ok(query_as(concat!(
        "SELECT ",
        columns!(),
        " FROM provider_key ORDER BY created_at, id"
    ))
    .fetch_all(pool)
    .await?)
}

pub async fn provider(pool: &PgPool, name: &str) -> Result<Option<String>, StoreError> {
    Ok(
        query_scalar("SELECT provider FROM provider_key WHERE name = $1")
            .bind(name)
            .fetch_optional(pool)
            .await?,
    )
}

pub async fn create(
    pool: &PgPool,
    name: &str,
    provider: &str,
    secret: VerifiedSecret<'_>,
) -> Result<CreateProviderKey, StoreError> {
    let mut tx = pool.begin().await?;
    let record: Option<ProviderKeyRecord> = query_as(concat!(
        "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, models,
                                  verified_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, statement_timestamp(), statement_timestamp())
         ON CONFLICT (name) DO NOTHING RETURNING ",
        columns!()
    ))
    .bind(name)
    .bind(provider)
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
    Ok(CreateProviderKey::Created(record))
}

pub async fn replace(
    pool: &PgPool,
    name: &str,
    secret: VerifiedSecret<'_>,
) -> Result<Option<ProviderKeyRecord>, StoreError> {
    Ok(query_as(concat!(
        "UPDATE provider_key
         SET sealed_secret = $2, key_id = $3, hint = $4, models = $5, revoked_at = NULL,
             verified_at = statement_timestamp(), updated_at = statement_timestamp()
         WHERE name = $1 RETURNING ",
        columns!()
    ))
    .bind(name)
    .bind(secret.sealed)
    .bind(secret.key_id)
    .bind(secret.hint)
    .bind(secret.models)
    .fetch_optional(pool)
    .await?)
}

pub async fn revoke(pool: &PgPool, name: &str) -> Result<(), StoreError> {
    query(
        "UPDATE provider_key
         SET sealed_secret = NULL, key_id = NULL,
             revoked_at = statement_timestamp(), updated_at = statement_timestamp()
         WHERE name = $1 AND revoked_at IS NULL",
    )
    .bind(name)
    .execute(pool)
    .await?;
    Ok(())
}
