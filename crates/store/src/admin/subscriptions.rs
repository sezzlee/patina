use chrono::{DateTime, Utc};
use patina_contracts::admin::{SUBSCRIPTION_CALLBACK_MAX_BYTES, SubscriptionProvider};
use serde_json::Value;
use sqlx::{FromRow, PgPool, query, query_as};
use uuid::Uuid;

use crate::{
    StoreError,
    provider::provider_capacity::{Credential, create_default_scope},
};

#[derive(FromRow)]
pub struct SubscriptionAccountRecord {
    id: Uuid,
    pub name: String,
    #[sqlx(try_from = "String")]
    pub provider: SubscriptionProvider,
    pub status: String,
    pub plan_type: Option<String>,
    pub login_kind: Option<String>,
    pub login_user_code: Option<String>,
    pub login_url: Option<String>,
    pub login_expires_at: Option<DateTime<Utc>>,
    pub rate_limits: Option<Value>,
    pub models: Value,
    pub refreshed_at: Option<DateTime<Utc>>,
    pub refresh_requested_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    #[sqlx(default)]
    pub last_used_at: Option<DateTime<Utc>>,
}

macro_rules! columns {
    () => {
        "id, name, provider, status, plan_type, login_kind, login_user_code, login_url,
         login_expires_at, rate_limits, models, refreshed_at, refresh_requested_at, created_at"
    };
}

pub enum CreateSubscriptionAccount {
    Created(Box<SubscriptionAccountRecord>),
    NameTaken,
}

pub async fn list(pool: &PgPool) -> Result<Vec<SubscriptionAccountRecord>, StoreError> {
    Ok(query_as(concat!(
        "SELECT a.*, u.started_at AS last_used_at
         FROM (SELECT ",
        columns!(),
        " FROM subscription_account) a
         LEFT JOIN LATERAL (
             SELECT c.started_at FROM operator_model_call c
             WHERE c.credential_id = a.id ORDER BY c.started_at DESC LIMIT 1
         ) u ON true
         ORDER BY a.created_at, a.id"
    ))
    .fetch_all(pool)
    .await?)
}

#[derive(Debug, PartialEq, Eq)]
pub enum RequestRefresh {
    Requested,
    NotFound,
    NotActive,
}

pub async fn request_refresh(pool: &PgPool, name: &str) -> Result<RequestRefresh, StoreError> {
    let mut transaction = pool.begin().await?;
    let account: Option<(String,)> = query_as(
        "SELECT status FROM subscription_account WHERE name = $1 AND revoked_at IS NULL
         FOR NO KEY UPDATE",
    )
    .bind(name)
    .fetch_optional(&mut *transaction)
    .await?;
    let outcome = match account {
        None => RequestRefresh::NotFound,
        Some((status,)) if status != "active" => RequestRefresh::NotActive,
        Some(_) => {
            query(
                "UPDATE subscription_account
                 SET refresh_requested_at = coalesce(refresh_requested_at, clock_timestamp())
                 WHERE name = $1",
            )
            .bind(name)
            .execute(&mut *transaction)
            .await?;
            RequestRefresh::Requested
        }
    };
    transaction.commit().await?;
    Ok(outcome)
}

pub async fn create(
    pool: &PgPool,
    name: &str,
    provider: SubscriptionProvider,
) -> Result<CreateSubscriptionAccount, StoreError> {
    let mut tx = pool.begin().await?;
    let record: Option<SubscriptionAccountRecord> = query_as(concat!(
        "INSERT INTO subscription_account (name, provider) VALUES ($1, $2)
         ON CONFLICT (name) DO NOTHING RETURNING ",
        columns!()
    ))
    .bind(name)
    .bind(provider.as_str())
    .fetch_optional(&mut *tx)
    .await?;
    let Some(record) = record else {
        return Ok(CreateSubscriptionAccount::NameTaken);
    };
    create_default_scope(
        &mut tx,
        Credential {
            provider_key_id: None,
            subscription_account_id: Some(record.id),
        },
    )
    .await?;
    tx.commit().await?;
    Ok(CreateSubscriptionAccount::Created(Box::new(record)))
}

pub async fn request_login(
    pool: &PgPool,
    name: &str,
) -> Result<Option<SubscriptionAccountRecord>, StoreError> {
    let mut tx = pool.begin().await?;
    let record: Option<SubscriptionAccountRecord> = query_as(concat!(
        "SELECT ",
        columns!(),
        " FROM subscription_account WHERE name = $1 FOR UPDATE"
    ))
    .bind(name)
    .fetch_optional(&mut *tx)
    .await?;
    let updated = match record {
        Some(row) if matches!(row.status.as_str(), "expired" | "revoked") => Some(
            query_as(concat!(
                "UPDATE subscription_account SET status = 'awaiting_login', revoked_at = NULL,
                        login_kind = NULL, login_user_code = NULL, login_url = NULL,
                        login_expires_at = NULL, login_sealed_pending = NULL, login_callback = NULL,
                        keeper_lease = NULL, keeper_until = NULL
                 WHERE name = $1 RETURNING ",
                columns!()
            ))
            .bind(name)
            .fetch_one(&mut *tx)
            .await?,
        ),
        unchanged => unchanged,
    };
    tx.commit().await?;
    Ok(updated)
}

#[derive(Debug, PartialEq, Eq)]
pub enum SubmitLoginCallback {
    Accepted,
    NotFound,
    Conflict,
    Expired,
    Invalid,
}

pub async fn submit_login_callback(
    pool: &PgPool,
    name: &str,
    callback: &str,
) -> Result<SubmitLoginCallback, StoreError> {
    if callback.trim().is_empty()
        || callback.len() > SUBSCRIPTION_CALLBACK_MAX_BYTES
        || callback.contains('\0')
    {
        return Ok(SubmitLoginCallback::Invalid);
    }

    let mut tx = pool.begin().await?;
    let row: Option<(String, Option<String>)> =
        query_as("SELECT status, login_kind FROM subscription_account WHERE name = $1 FOR UPDATE")
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?;

    let outcome = if let Some((status, kind)) = row {
        if status != "awaiting_login" || kind.as_deref() != Some("paste") {
            SubmitLoginCallback::Conflict
        } else {
            // An accepted callback keeps the login open long enough for a worker to complete
            // it, so one pasted just before expiry is not dropped for a fresh login.
            let stored: Option<bool> = sqlx::query_scalar(
                "UPDATE subscription_account SET login_callback = $2,
                        login_expires_at = greatest(login_expires_at,
                                                    clock_timestamp() + interval '5 minutes')
                 WHERE name = $1 AND login_callback IS NULL AND login_expires_at > clock_timestamp()
                 RETURNING true",
            )
            .bind(name)
            .bind(callback)
            .fetch_optional(&mut *tx)
            .await?;
            if stored.is_some() {
                SubmitLoginCallback::Accepted
            } else {
                let expired: bool = sqlx::query_scalar(
                    "SELECT login_expires_at <= clock_timestamp() FROM subscription_account WHERE name = $1",
                )
                .bind(name)
                .fetch_one(&mut *tx)
                .await?;
                if expired {
                    SubmitLoginCallback::Expired
                } else {
                    SubmitLoginCallback::Conflict
                }
            }
        }
    } else {
        SubmitLoginCallback::NotFound
    };
    tx.commit().await?;
    Ok(outcome)
}

pub async fn revoke(pool: &PgPool, name: &str) -> Result<bool, StoreError> {
    let updated = query(
        "UPDATE subscription_account SET status = 'revoked', revoked_at = clock_timestamp(),
                sealed_auth = NULL, access_expires_at = NULL,
                login_kind = NULL, login_user_code = NULL, login_url = NULL,
                login_expires_at = NULL, login_sealed_pending = NULL, login_callback = NULL,
                keeper_lease = NULL, keeper_until = NULL
         WHERE name = $1 AND status <> 'revoked'",
    )
    .bind(name)
    .execute(pool)
    .await?;
    Ok(updated.rows_affected() == 1)
}
