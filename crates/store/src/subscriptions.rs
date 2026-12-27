use chrono::{DateTime, TimeDelta, Utc};
use patina_contracts::admin::{SubscriptionModel, SubscriptionProvider};
use serde_json::Value;
use sqlx::{PgPool, query, query_as};
use uuid::Uuid;

use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
};

pub struct KeeperLease {
    pub id: Uuid,
    pub token: Uuid,
    pub name: String,
    pub provider: SubscriptionProvider,
}

pub enum SubscriptionChore {
    Login(KeeperLease),
    Refresh(KeeperLease, SealedSignIn),
}

#[derive(Clone, Copy)]
pub enum SubscriptionChoreKind {
    Login,
    Refresh,
}

#[derive(sqlx::FromRow)]
pub struct SealedSignIn {
    pub sealed_auth: Vec<u8>,
    pub access_expires_at: Option<DateTime<Utc>>,
}

pub struct SignInUpdate<'a> {
    pub sealed_auth: &'a [u8],
    pub expires_at: DateTime<Utc>,
    pub account_id: &'a str,
    pub plan_type: Option<&'a str>,
}

pub struct SubscriptionMetadata<'a> {
    pub rate_limits: Option<&'a Value>,
    pub models: Option<&'a Value>,
}

pub async fn claim_subscription_chore(
    pool: &PgPool,
    account: Option<Uuid>,
) -> Result<Option<SubscriptionChore>, StoreError> {
    claim_subscription_chore_of_kind(pool, account, None, &ALL_PROVIDERS).await
}

const ALL_PROVIDERS: [SubscriptionProvider; 3] = [
    SubscriptionProvider::Chatgpt,
    SubscriptionProvider::Antigravity,
    SubscriptionProvider::Claude,
];

#[derive(sqlx::FromRow)]
struct ClaimedChore {
    id: Uuid,
    name: String,
    #[sqlx(try_from = "String")]
    provider: SubscriptionProvider,
    sealed_auth: Option<Vec<u8>>,
    access_expires_at: Option<DateTime<Utc>>,
}

/// Claims a chore only for accounts of `providers`, so a keeper never holds an account's
/// lease for a provider it cannot sign in to or refresh.
pub async fn claim_subscription_chore_of_kind(
    pool: &PgPool,
    account: Option<Uuid>,
    kind: Option<SubscriptionChoreKind>,
    providers: &[SubscriptionProvider],
) -> Result<Option<SubscriptionChore>, StoreError> {
    let token = Uuid::new_v4();
    let providers: Vec<&str> = providers.iter().map(|provider| provider.as_str()).collect();
    let row: Option<ClaimedChore> = query_as(
        "UPDATE subscription_account SET keeper_lease = $1,
                keeper_until = clock_timestamp() + interval '20 minutes'
         WHERE id = (
             SELECT id FROM subscription_account
             WHERE ($2::uuid IS NULL OR id = $2) AND revoked_at IS NULL
               AND provider = ANY ($4::text[])
               AND (keeper_until IS NULL OR keeper_until <= clock_timestamp())
               AND (
                   ($3::boolean IS NOT FALSE AND status = 'awaiting_login' AND
                       (login_expires_at IS NULL OR login_expires_at <= clock_timestamp()
                        OR (login_kind = 'paste' AND login_callback IS NOT NULL)))
                   OR ($3 IS NOT TRUE AND status = 'active' AND (
                       refresh_requested_at IS NOT NULL OR access_expires_at IS NULL
                       OR access_expires_at <= clock_timestamp() + interval '15 minutes'
                       OR refreshed_at IS NULL
                       OR refreshed_at <= clock_timestamp() - interval '30 minutes'
                   ))
               )
             ORDER BY refresh_requested_at NULLS LAST, created_at, id
             LIMIT 1 FOR UPDATE SKIP LOCKED
         )
         RETURNING id, name, provider, sealed_auth, access_expires_at",
    )
    .bind(token)
    .bind(account)
    .bind(kind.map(|kind| matches!(kind, SubscriptionChoreKind::Login)))
    .bind(&providers)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|claimed| {
        let lease = KeeperLease {
            id: claimed.id,
            token,
            name: claimed.name,
            provider: claimed.provider,
        };
        match claimed.sealed_auth {
            Some(sealed_auth) => SubscriptionChore::Refresh(
                lease,
                SealedSignIn {
                    sealed_auth,
                    access_expires_at: claimed.access_expires_at,
                },
            ),
            None => SubscriptionChore::Login(lease),
        }
    }))
}

pub async fn record_subscription_login_code(
    pool: &PgPool,
    lease: &KeeperLease,
    code: &str,
    url: &str,
    expires_at: DateTime<Utc>,
) -> Result<bool, StoreError> {
    Ok(query(
        "UPDATE subscription_account SET login_kind = 'device_code', login_user_code = $3,
                login_url = $4, login_expires_at = $5
         WHERE id = $1 AND keeper_lease = $2 AND keeper_until > clock_timestamp()
           AND status = 'awaiting_login' AND revoked_at IS NULL",
    )
    .bind(lease.id)
    .bind(lease.token)
    .bind(code)
    .bind(url)
    .bind(expires_at)
    .execute(pool)
    .await?
    .rows_affected()
        == 1)
}

pub async fn clear_subscription_login_code(
    pool: &PgPool,
    lease: &KeeperLease,
) -> Result<bool, StoreError> {
    let updated = query(
        "UPDATE subscription_account SET login_kind = NULL, login_user_code = NULL,
                login_url = NULL, login_expires_at = NULL
         WHERE id = $1 AND keeper_lease = $2 AND keeper_until > clock_timestamp()
           AND status = 'awaiting_login' AND revoked_at IS NULL",
    )
    .bind(lease.id)
    .bind(lease.token)
    .execute(pool)
    .await?;
    Ok(updated.rows_affected() == 1)
}

pub enum PasteLogin {
    LostLease,
    Start,
    Complete {
        url: String,
        expires_at: DateTime<Utc>,
        sealed_pending: Vec<u8>,
        callback: String,
    },
    Waiting,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PasteLoginUpdate {
    Updated,
    LostLease,
}

pub async fn read_paste_login(
    pool: &PgPool,
    lease: &KeeperLease,
) -> Result<PasteLogin, StoreError> {
    #[derive(sqlx::FromRow)]
    struct PendingRow {
        login_url: Option<String>,
        live_expires_at: Option<DateTime<Utc>>,
        login_sealed_pending: Option<Vec<u8>>,
        login_callback: Option<String>,
    }

    let row: Option<PendingRow> = query_as(
        "SELECT login_url, CASE WHEN login_expires_at > clock_timestamp()
                    THEN login_expires_at END AS live_expires_at, login_sealed_pending, login_callback
         FROM subscription_account
         WHERE id = $1 AND keeper_lease = $2 AND keeper_until > clock_timestamp()
           AND status = 'awaiting_login' AND revoked_at IS NULL",
    )
    .bind(lease.id)
    .bind(lease.token)
    .fetch_optional(pool)
    .await?;
    Ok(match row {
        None => PasteLogin::LostLease,
        Some(PendingRow {
            login_url: Some(url),
            live_expires_at: Some(expires_at),
            login_sealed_pending: Some(sealed_pending),
            login_callback: Some(callback),
        }) => PasteLogin::Complete {
            url,
            expires_at,
            sealed_pending,
            callback,
        },
        Some(PendingRow {
            live_expires_at: Some(_),
            ..
        }) => PasteLogin::Waiting,
        Some(_) => PasteLogin::Start,
    })
}

pub async fn record_paste_login(
    pool: &PgPool,
    lease: &KeeperLease,
    url: &str,
    expires_at: DateTime<Utc>,
    sealed_pending: &[u8],
) -> Result<PasteLoginUpdate, StoreError> {
    let updated = query(
        "UPDATE subscription_account SET login_kind = 'paste', login_user_code = NULL,
                login_url = $3, login_expires_at = $4, login_sealed_pending = $5, login_callback = NULL
         WHERE id = $1 AND keeper_lease = $2 AND keeper_until > clock_timestamp()
           AND status = 'awaiting_login' AND revoked_at IS NULL",
    )
    .bind(lease.id)
    .bind(lease.token)
    .bind(url)
    .bind(expires_at)
    .bind(sealed_pending)
    .execute(pool)
    .await?;
    Ok(paste_login_update(updated.rows_affected()))
}

pub async fn clear_paste_callback(
    pool: &PgPool,
    lease: &KeeperLease,
) -> Result<PasteLoginUpdate, StoreError> {
    let updated = query(
        "UPDATE subscription_account SET login_callback = NULL
         WHERE id = $1 AND keeper_lease = $2 AND keeper_until > clock_timestamp()
           AND status = 'awaiting_login' AND login_kind = 'paste' AND revoked_at IS NULL",
    )
    .bind(lease.id)
    .bind(lease.token)
    .execute(pool)
    .await?;
    Ok(paste_login_update(updated.rows_affected()))
}

fn paste_login_update(rows: u64) -> PasteLoginUpdate {
    if rows == 1 {
        PasteLoginUpdate::Updated
    } else {
        PasteLoginUpdate::LostLease
    }
}

pub async fn complete_subscription_login(
    pool: &PgPool,
    lease: &KeeperLease,
    sign_in: SignInUpdate<'_>,
) -> Result<(), StoreError> {
    query(
        "UPDATE subscription_account SET status = 'active',
                sealed_auth = $3, access_expires_at = $4, provider_account_id = NULLIF($5, ''),
                models = CASE WHEN provider_account_id = NULLIF($5, '') THEN models ELSE '[]'::jsonb END,
                models_refreshed_at = CASE WHEN provider_account_id = NULLIF($5, '') THEN models_refreshed_at END,
                plan_type = $6, login_user_code = NULL, login_url = NULL,
                login_expires_at = NULL, login_kind = NULL, login_sealed_pending = NULL,
                login_callback = NULL, refreshed_at = NULL, refresh_requested_at = NULL,
                keeper_lease = NULL, keeper_until = NULL
         WHERE id = $1 AND keeper_lease = $2 AND keeper_until > clock_timestamp()
           AND status = 'awaiting_login' AND revoked_at IS NULL",
    )
    .bind(lease.id)
    .bind(lease.token)
    .bind(sign_in.sealed_auth)
    .bind(sign_in.expires_at)
    .bind(sign_in.account_id)
    .bind(sign_in.plan_type)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn record_subscription_refresh(
    pool: &PgPool,
    lease: &KeeperLease,
    sign_in: SignInUpdate<'_>,
    metadata: SubscriptionMetadata<'_>,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let updated = query(
        "UPDATE subscription_account SET sealed_auth = $3, access_expires_at = $4,
                provider_account_id = NULLIF($5, ''), plan_type = COALESCE($6, plan_type),
                rate_limits = COALESCE($7, rate_limits),
                models = COALESCE($8, CASE WHEN provider_account_id IS DISTINCT FROM NULLIF($5, '')
                                           THEN '[]'::jsonb ELSE models END),
                models_refreshed_at = CASE WHEN $8 IS NOT NULL THEN statement_timestamp()
                    WHEN provider_account_id IS NOT DISTINCT FROM NULLIF($5, '') THEN models_refreshed_at END,
                refreshed_at = clock_timestamp(),
                refresh_requested_at = NULL, keeper_lease = NULL, keeper_until = NULL
         WHERE id = $1 AND keeper_lease = $2 AND keeper_until > clock_timestamp()
           AND status = 'active' AND revoked_at IS NULL",
    )
    .bind(lease.id)
    .bind(lease.token)
    .bind(sign_in.sealed_auth)
    .bind(sign_in.expires_at)
    .bind(sign_in.account_id)
    .bind(sign_in.plan_type)
    .bind(metadata.rate_limits)
    .bind(metadata.models.filter(|list| crate::admin::models::complete(list)))
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if updated == 1
        && let Some(limits) = metadata.rate_limits
    {
        let (until, unknown) = blocked_until(limits);
        crate::provider_capacity::set_subscription_window(&mut tx, lease.id, until, unknown)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

fn blocked_until(limits: &Value) -> (Option<DateTime<Utc>>, bool) {
    let now = Utc::now();
    let blocked = limits["ordinaryUsageAllowed"].as_bool() == Some(false);
    let reset = ["primary", "secondary"]
        .iter()
        .filter_map(|name| {
            let window = &limits[name];
            if !window["usedPercent"]
                .as_f64()
                .is_some_and(|used| used >= 100.0)
            {
                return None;
            }
            DateTime::parse_from_rfc3339(window["resetsAt"].as_str()?)
                .ok()
                .map(|reset| reset.with_timezone(&Utc))
                .filter(|reset| *reset > now)
        })
        .max();
    // This short dispatch cooldown is a polling fallback, not a provider reset.
    if blocked && reset.is_none() {
        (Some(now + TimeDelta::minutes(1)), true)
    } else {
        (reset, false)
    }
}

pub async fn expire_subscription_account(
    pool: &PgPool,
    lease: &KeeperLease,
) -> Result<(), StoreError> {
    query(
        "UPDATE subscription_account SET status = 'expired', sealed_auth = NULL,
                access_expires_at = NULL, refresh_requested_at = NULL,
                keeper_lease = NULL, keeper_until = NULL
         WHERE id = $1 AND keeper_lease = $2 AND keeper_until > clock_timestamp()
           AND status = 'active' AND revoked_at IS NULL",
    )
    .bind(lease.id)
    .bind(lease.token)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn release_subscription_chore(
    pool: &PgPool,
    lease: &KeeperLease,
) -> Result<(), StoreError> {
    query(
        "UPDATE subscription_account SET keeper_lease = NULL, keeper_until = NULL
         WHERE id = $1 AND keeper_lease = $2",
    )
    .bind(lease.id)
    .bind(lease.token)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn postpone_subscription_chore(
    pool: &PgPool,
    lease: &KeeperLease,
    seconds: i32,
) -> Result<(), StoreError> {
    query(
        "UPDATE subscription_account
         SET keeper_until = clock_timestamp() + $3 * interval '1 second'
         WHERE id = $1 AND keeper_lease = $2 AND keeper_until > clock_timestamp()
           AND status IN ('active', 'awaiting_login') AND revoked_at IS NULL",
    )
    .bind(lease.id)
    .bind(lease.token)
    .bind(seconds)
    .execute(pool)
    .await?;
    Ok(())
}

macro_rules! running_subscription {
    () => {
        "SELECT FROM run r
         JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
         JOIN attempt attempt ON attempt.run_id = r.id AND attempt.fence = r.fence
                             AND attempt.subscription_account_id = a.id
         WHERE r.application_id = $1 AND r.id = $2 AND r.fence = $3
           AND r.status = 'running' AND r.lease_expires_at > clock_timestamp()
           AND p.credential_ref = a.provider || ':' || a.name"
    };
}

/// The reasoning efforts the account's stored catalog lists for `model`, or `None` when the
/// account or the model is not in it.
pub async fn subscription_model_efforts(
    pool: &PgPool,
    provider: SubscriptionProvider,
    name: &str,
    model: &str,
) -> Result<Option<Vec<String>>, StoreError> {
    let row: Option<(sqlx::types::Json<Vec<SubscriptionModel>>,)> = query_as(
        "SELECT models FROM subscription_account
         WHERE provider = $1 AND name = $2 AND revoked_at IS NULL",
    )
    .bind(provider.as_str())
    .bind(name)
    .fetch_optional(pool)
    .await?;
    Ok(row.and_then(|(models,)| {
        models
            .0
            .into_iter()
            .find(|entry| entry.id == model)
            .map(|entry| entry.efforts)
    }))
}

pub async fn read_subscription_sign_in(
    pool: &PgPool,
    run: RunFence,
    provider: SubscriptionProvider,
    name: &str,
) -> Result<Option<SealedSignIn>, StoreError> {
    Ok(query_as(concat!(
        "SELECT a.sealed_auth, a.access_expires_at FROM subscription_account a
         WHERE a.provider = $4 AND a.name = $5 AND a.status = 'active' AND a.revoked_at IS NULL
           AND EXISTS (",
        running_subscription!(),
        ")",
    ))
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(provider.as_str())
    .bind(name)
    .fetch_optional(pool)
    .await?)
}

pub async fn request_subscription_refresh(
    pool: &PgPool,
    run: RunFence,
    provider: SubscriptionProvider,
    name: &str,
    observed: &SealedSignIn,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    query(
        "SELECT id FROM subscription_account WHERE provider = $1 AND name = $2 FOR NO KEY UPDATE",
    )
    .bind(provider.as_str())
    .bind(name)
    .execute(&mut *tx)
    .await?;
    query(concat!(
        "UPDATE subscription_account a SET refresh_requested_at = clock_timestamp()
         WHERE a.provider = $4 AND a.name = $5 AND a.status = 'active' AND a.revoked_at IS NULL
           AND a.refresh_requested_at IS NULL AND a.sealed_auth = $6
           AND EXISTS (",
        running_subscription!(),
        ")",
    ))
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(provider.as_str())
    .bind(name)
    .bind(&observed.sealed_auth)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn globally_blocked_usage_only_uses_exhausted_windows() {
        let now = Utc::now();
        let reset = now + chrono::TimeDelta::hours(1);
        let later_reset = now + chrono::TimeDelta::days(6);
        let limits = json!({
            "ordinaryUsageAllowed": false,
            "primary": {"usedPercent": 100, "resetsAt": reset.to_rfc3339()},
            "secondary": {"usedPercent": 20, "resetsAt": later_reset.to_rfc3339()},
        });
        assert_eq!(blocked_until(&limits), (Some(reset), false));
    }

    #[test]
    fn globally_blocked_usage_without_an_exhausted_window_uses_a_short_cooldown() {
        let now = Utc::now();
        let reset = now + TimeDelta::days(6);
        let (until, unknown) = blocked_until(&json!({
            "ordinaryUsageAllowed": false,
            "secondary": {"usedPercent": 20, "resetsAt": reset.to_rfc3339()},
        }));
        assert!(unknown);
        let until = until.unwrap();
        assert!(until >= now + TimeDelta::minutes(1));
        assert!(until <= Utc::now() + TimeDelta::minutes(1));
    }
}
