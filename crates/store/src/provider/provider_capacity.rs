use chrono::{DateTime, Utc};
use patina_contracts::admin::SubscriptionProvider;
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    run::fence::{RunFence, lock_run_fence},
};

#[derive(Clone, Copy, Default)]
pub(crate) struct Credential {
    pub provider_key_id: Option<Uuid>,
    pub subscription_account_id: Option<Uuid>,
}

pub(crate) struct Admission {
    pub credential: Credential,
    scopes: Vec<Uuid>,
}

#[derive(Clone, Copy)]
pub enum CooldownReason {
    RateLimited,
    SubscriptionWindow,
    Transient,
}

impl CooldownReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::SubscriptionWindow => "subscription_window",
            Self::Transient => "transient",
            Self::RateLimited => "provider_rate_limited",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Deferral {
    Cooldown,
    Concurrency,
}

impl Deferral {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Cooldown => "provider_cooldown",
            Self::Concurrency => "provider_concurrency",
        }
    }
}

// Both credential names are globally unique in the current credential catalog.
macro_rules! credential_lookup {
    ($reference:literal) => {
        concat!(
            "SELECT id AS provider_key_id, NULL::uuid AS subscription_account_id
             FROM provider_key WHERE revoked_at IS NULL AND name =
                CASE WHEN starts_with(",
            $reference,
            ", 'apikey:') THEN substr(",
            $reference,
            ", 8) END
             UNION ALL
             SELECT NULL::uuid, id FROM subscription_account
             WHERE status = 'active' AND revoked_at IS NULL
               AND provider = split_part(",
            $reference,
            ", ':', 1)
               AND name = CASE WHEN strpos(",
            $reference,
            ", ':') > 0 THEN substr(",
            $reference,
            ", strpos(",
            $reference,
            ", ':') + 1) END"
        )
    };
}

macro_rules! effective_cooldown {
    () => {
        "GREATEST(lim.cooldown_until, lim.subscription_window_until)"
    };
}

macro_rules! live_permits {
    () => {
        live_permits!("statement_timestamp()")
    };
    ($now:literal) => {
        concat!(
            "SELECT count(*) FROM provider_run_permit permit
             JOIN run held ON (held.application_id, held.id) = (permit.application_id, permit.run_id)
             WHERE permit.scope_id = lim.id AND held.status = 'running'
               AND held.fence = permit.fence AND held.lease_expires_at > ",
            $now
        )
    };
}

pub(crate) use {credential_lookup, effective_cooldown, live_permits};

async fn scopes(tx: &mut PgConnection, credential: Credential) -> Result<Vec<Uuid>, StoreError> {
    let (own, shared) = lock_credential_mapping(tx, credential).await?;
    Ok(std::iter::once(own).chain(shared).collect())
}

pub(crate) async fn lock_credential_mapping(
    tx: &mut PgConnection,
    credential: Credential,
) -> Result<(Uuid, Option<Uuid>), StoreError> {
    let mapping = query_as(
        "SELECT scope_id, shared_scope_id
         FROM provider_credential_limit
         WHERE provider_key_id = $1 OR subscription_account_id = $2 FOR SHARE",
    )
    .bind(credential.provider_key_id)
    .bind(credential.subscription_account_id)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(mapping) = mapping {
        return Ok(mapping);
    }

    // The caller holds the credential row lock when creating its default scope.
    Ok((create_default_scope(tx, credential).await?, None))
}

pub(crate) async fn create_default_scope(
    tx: &mut PgConnection,
    credential: Credential,
) -> Result<Uuid, StoreError> {
    Ok(query_scalar(
        "WITH own AS (INSERT INTO provider_limit_scope DEFAULT VALUES RETURNING id)
         INSERT INTO provider_credential_limit (scope_id, provider_key_id, subscription_account_id)
         SELECT id, $1, $2 FROM own RETURNING scope_id",
    )
    .bind(credential.provider_key_id)
    .bind(credential.subscription_account_id)
    .fetch_one(tx)
    .await?)
}

pub(crate) async fn lock_scopes(tx: &mut PgConnection, scopes: &[Uuid]) -> Result<(), StoreError> {
    query("SELECT id FROM provider_limit_scope WHERE id = ANY($1) ORDER BY id FOR NO KEY UPDATE")
        .bind(scopes)
        .fetch_all(tx)
        .await?;
    Ok(())
}

pub(crate) async fn check_claim(
    tx: &mut PgConnection,
    reference: Option<&str>,
    retry_provider: bool,
) -> Result<Result<Admission, Deferral>, StoreError> {
    let mut credential = Credential::default();
    if let Some(name) = reference.and_then(|value| value.strip_prefix("apikey:")) {
        credential.provider_key_id = query_scalar(
            "SELECT id FROM provider_key WHERE name = $1 AND revoked_at IS NULL FOR NO KEY UPDATE",
        )
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?;
    } else if let Some((provider, name)) =
        reference.and_then(SubscriptionProvider::parse_credential_ref)
    {
        credential.subscription_account_id = query_scalar(
            "SELECT id FROM subscription_account
             WHERE provider = $1 AND name = $2 AND status = 'active' AND revoked_at IS NULL
             FOR NO KEY UPDATE",
        )
        .bind(provider.as_str())
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?;
    }
    if credential.provider_key_id.is_none() && credential.subscription_account_id.is_none() {
        return Ok(Ok(Admission {
            credential: Credential::default(),
            scopes: Vec::new(),
        }));
    }
    let scopes = scopes(tx, credential).await?;
    lock_scopes(tx, &scopes).await?;
    let blocked: (bool, bool) = query_as(concat!(
        "SELECT COALESCE(bool_or(cooling), false), COALESCE(bool_or(is_full), false) FROM (
             SELECT ",
        effective_cooldown!(),
        " > statement_timestamp() OR lim.credit_exhausted_at IS NOT NULL AS cooling,
                    CASE WHEN max_concurrent IS NOT NULL THEN (",
        live_permits!(),
        ") >= max_concurrent ELSE false END AS is_full
             FROM provider_limit_scope lim WHERE id = ANY($1)
         ) g",
    ))
    .bind(&scopes)
    .fetch_one(&mut *tx)
    .await?;
    if blocked.0 && !retry_provider {
        return Ok(Err(Deferral::Cooldown));
    }
    if blocked.1 {
        return Ok(Err(Deferral::Concurrency));
    }
    Ok(Ok(Admission { credential, scopes }))
}

impl Admission {
    pub(crate) async fn acquire(
        &self,
        tx: &mut PgConnection,
        run: RunFence,
    ) -> Result<(), StoreError> {
        if !self.scopes.is_empty() {
            query(
                "INSERT INTO provider_run_permit (scope_id, application_id, run_id, fence)
                 SELECT scope_id, $2, $3, $4 FROM unnest($1::uuid[]) AS scope_id",
            )
            .bind(&self.scopes)
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .bind(run.fence)
            .execute(tx)
            .await?;
        }
        Ok(())
    }
}

async fn raise_cooldown(
    tx: &mut PgConnection,
    scopes: &[Uuid],
    until: DateTime<Utc>,
    reason: CooldownReason,
) -> Result<(), StoreError> {
    query(
        "UPDATE provider_limit_scope SET cooldown_until = $2, cooldown_reason = $3,
             updated_at = clock_timestamp()
         WHERE id = ANY($1) AND (cooldown_until IS NULL OR cooldown_until < $2)",
    )
    .bind(scopes)
    .bind(until)
    .bind(reason.as_str())
    .execute(tx)
    .await?;
    Ok(())
}

/// Returns the longest stored cooldown, or `None` if the run lost its lease.
pub async fn record_run_cooldown(
    pool: &PgPool,
    run: RunFence,
    until: DateTime<Utc>,
    reason: CooldownReason,
) -> Result<Option<DateTime<Utc>>, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let scopes: Vec<Uuid> = query_scalar(
        "SELECT scope_id FROM provider_run_permit
         WHERE application_id = $1 AND run_id = $2 AND fence = $3",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_all(&mut *tx)
    .await?;
    lock_scopes(&mut tx, &scopes).await?;
    let active = query_scalar::<_, Uuid>(
        "SELECT id FROM run WHERE application_id = $1 AND id = $2 AND fence = $3
         AND status = 'running' AND lease_expires_at > clock_timestamp()",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    if active.is_none() {
        return Ok(None);
    }
    raise_cooldown(&mut tx, &scopes, until, reason).await?;
    let until = query_scalar(concat!(
        "SELECT GREATEST($2::timestamptz, max(",
        effective_cooldown!(),
        "))
         FROM provider_limit_scope lim WHERE id = ANY($1)"
    ))
    .bind(&scopes)
    .bind(until)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(until))
}

#[derive(Clone, Copy)]
pub enum CreditSignal {
    StructuredRefusal,
    SuccessfulCall,
}

/// A credential's own scope is shared across applications. Only a live
/// permit for the observed call authorizes changing that scope.
pub async fn observe_credit(
    pool: &PgPool,
    run: RunFence,
    signal: CreditSignal,
) -> Result<(), StoreError> {
    query(
        "UPDATE provider_limit_scope lim
         SET credit_exhausted_at = CASE WHEN $4 THEN clock_timestamp() END
         FROM provider_run_permit p
         JOIN provider_credential_limit c ON c.scope_id=p.scope_id
         JOIN run r ON (r.application_id,r.id,r.fence)=(p.application_id,p.run_id,p.fence)
         WHERE (p.application_id,p.run_id,p.fence)=($1,$2,$3)
           AND lim.id=p.scope_id AND r.status='running' AND r.lease_expires_at>clock_timestamp()
           AND (lim.credit_exhausted_at IS NOT NULL) <> $4",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(matches!(signal, CreditSignal::StructuredRefusal))
    .execute(pool)
    .await?;
    Ok(())
}

pub enum ModelAdmission {
    Ready,
    CoolingUntil(DateTime<Utc>),
    Window(DateTime<Utc>, bool),
    Credit(Option<DateTime<Utc>>),
    CancelRequested,
    FenceLost,
}

/// Defer the refusal until the parent has checkpointed the delegate tool result.
/// A child has no independent run or resumable tool boundary.
pub async fn defer_provider_credit(
    pool: &PgPool,
    run: RunFence,
    reset: Option<DateTime<Utc>>,
) -> Result<bool, StoreError> {
    Ok(query("UPDATE run SET delegated_provider_credit=jsonb_build_object('reset',$4::timestamptz)
        WHERE (application_id,id,fence)=($1,$2,$3) AND status='running' AND lease_expires_at>clock_timestamp()")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(reset)
        .execute(pool).await?.rows_affected()==1)
}

pub async fn model_admission(pool: &PgPool, run: RunFence) -> Result<ModelAdmission, StoreError> {
    let result: Option<(bool, Option<DateTime<Utc>>, Option<String>)> = query_as(concat!(
        "SELECT r.cancel_requested_at IS NOT NULL,
                CASE WHEN r.delegated_provider_credit IS NOT NULL THEN (r.delegated_provider_credit->>'reset')::timestamptz ELSE block.until END,
                CASE WHEN r.delegated_provider_credit IS NOT NULL THEN 'provider_credit' ELSE block.reason END
         FROM run r LEFT JOIN LATERAL (
             SELECT CASE WHEN lim.credit_exhausted_at IS NULL AND NOT (lim.subscription_reset_unknown AND lim.subscription_window_until>statement_timestamp()) THEN ",effective_cooldown!()," END AS until,
                CASE WHEN lim.credit_exhausted_at IS NOT NULL OR
                          (lim.subscription_reset_unknown AND lim.subscription_window_until>statement_timestamp()) THEN 'provider_credit'
                     WHEN lim.subscription_window_until=",effective_cooldown!()," THEN 'subscription_window'
                     ELSE lim.cooldown_reason END AS reason
             FROM provider_run_permit permit JOIN provider_limit_scope lim ON lim.id=permit.scope_id
             WHERE (permit.application_id, permit.run_id, permit.fence) = (r.application_id, r.id, r.fence)
               AND NOT r.retry_provider AND (lim.credit_exhausted_at IS NOT NULL OR ",effective_cooldown!()," > statement_timestamp())
             ORDER BY lim.credit_exhausted_at DESC NULLS LAST, ",effective_cooldown!()," DESC LIMIT 1
         ) block ON true
         WHERE r.application_id = $1 AND r.id = $2 AND r.fence = $3
           AND r.status = 'running' AND r.lease_expires_at > statement_timestamp()",
    ))
    .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence)
    .fetch_optional(pool).await?;
    Ok(match result {
        Some((true, ..)) => ModelAdmission::CancelRequested,
        Some((false, until, Some(reason))) if reason == "provider_credit" => {
            ModelAdmission::Credit(until)
        }
        Some((false, Some(until), Some(reason))) if reason == "transient" => {
            ModelAdmission::CoolingUntil(until)
        }
        Some((false, Some(until), reason)) => {
            ModelAdmission::Window(until, reason.as_deref() == Some("subscription_window"))
        }
        Some((false, None, _)) => ModelAdmission::Ready,
        None => ModelAdmission::FenceLost,
    })
}

pub(crate) async fn set_subscription_window(
    tx: &mut PgConnection,
    account: Uuid,
    until: Option<DateTime<Utc>>,
    unknown: bool,
) -> Result<(), StoreError> {
    let (own, _) = lock_credential_mapping(
        tx,
        Credential {
            provider_key_id: None,
            subscription_account_id: Some(account),
        },
    )
    .await?;
    query(
        "UPDATE provider_limit_scope SET subscription_window_until = $2,subscription_reset_unknown=$3,
                updated_at = clock_timestamp() WHERE id = $1",
    )
    .bind(own)
    .bind(until)
    .bind(unknown)
    .execute(tx)
    .await?;
    Ok(())
}
