use chrono::{DateTime, NaiveDate, Utc};
use patina_contracts::v1::{AllocationPolicy, ReconcileAttemptUsage};
use patina_contracts::{ApplicationId, AttemptId, RunId, SessionId, WorkflowId};
use sqlx::{FromRow, PgConnection, PgPool, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

use crate::StoreError;
use crate::applications::hash_api_key;
use crate::sessions::{ActorScope, AdmissionLock, lock_application_for_admission};

#[derive(Debug, FromRow)]
pub struct CreditAllocation {
    pub revision: i64,
    pub ceiling: i64,
    pub max_attempt_charge: i64,
    pub input_token_rate: i64,
    pub output_token_rate: i64,
    pub declared_provider_overshoot: i64,
    pub revoked: bool,
}

#[derive(Debug, FromRow)]
pub struct CreditBudget {
    pub period_start: NaiveDate,
    pub resets_at: DateTime<Utc>,
    #[sqlx(flatten)]
    pub allocation: CreditAllocation,
    pub held: i64,
    pub committed: i64,
}

pub async fn find_credit_write_application(
    pool: &PgPool,
    bearer: &str,
    tenant_id: &str,
    allocation_key: bool,
) -> Result<Option<ApplicationId>, StoreError> {
    let hash = hash_api_key(bearer);
    let application = if allocation_key {
        query_scalar(
            "SELECT application_id FROM allocation_write_key WHERE hash = $1 AND revoked_at IS NULL",
        )
        .bind(&hash[..])
        .fetch_optional(pool)
        .await?
    } else {
        query_scalar(
            "SELECT application_id FROM credit_write_key WHERE hash = $1 AND tenant_id = $2",
        )
        .bind(&hash[..])
        .bind(tenant_id)
        .fetch_optional(pool)
        .await?
    };
    Ok(application.map(ApplicationId))
}

pub enum AllocationWrite {
    Accepted(DateTime<Utc>),
    RevisionConflict,
    BelowLiability,
}

pub async fn publish_allocation(
    pool: &PgPool,
    application_id: ApplicationId,
    tenant_id: &str,
    policy: &AllocationPolicy,
) -> Result<AllocationWrite, StoreError> {
    let mut tx = pool.begin().await?;
    lock_application_for_admission(&mut tx, application_id, AdmissionLock::Exclusive).await?;
    let (period, resets_at): (NaiveDate, DateTime<Utc>) = query_as(
        "SELECT month, (month + interval '1 month') AT TIME ZONE 'UTC'
         FROM (SELECT credit_period_start() AS month) current_period",
    )
    .fetch_one(&mut *tx)
    .await?;
    if let Some(budget) =
        lock_current_credit_budget(&mut tx, application_id, tenant_id, Some(period)).await?
    {
        let current = AllocationPolicy::from(budget.allocation);
        if policy.revision <= current.revision {
            tx.commit().await?;
            return Ok(if *policy == current {
                AllocationWrite::Accepted(resets_at)
            } else {
                AllocationWrite::RevisionConflict
            });
        }
        if policy.ceiling < budget.held + budget.committed {
            tx.commit().await?;
            return Ok(AllocationWrite::BelowLiability);
        }
    }
    query(
        "INSERT INTO credit_allocation
            (application_id, tenant_id, revision, ceiling, max_attempt_charge,
             input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(application_id.0)
    .bind(tenant_id)
    .bind(policy.revision)
    .bind(policy.ceiling)
    .bind(policy.max_attempt_charge)
    .bind(policy.input_token_rate)
    .bind(policy.output_token_rate)
    .bind(policy.declared_provider_overshoot)
    .bind(policy.revoked)
    .execute(&mut *tx)
    .await?;
    query(
        "INSERT INTO credit_budget (application_id, tenant_id, period_start, allocation_revision, ceiling)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (application_id, tenant_id, period_start) DO UPDATE
         SET allocation_revision = EXCLUDED.allocation_revision, ceiling = EXCLUDED.ceiling",
    )
    .bind(application_id.0)
    .bind(tenant_id)
    .bind(period)
    .bind(policy.revision)
    .bind(policy.ceiling)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(AllocationWrite::Accepted(resets_at))
}

impl From<CreditAllocation> for AllocationPolicy {
    fn from(allocation: CreditAllocation) -> Self {
        Self {
            revision: allocation.revision,
            ceiling: allocation.ceiling,
            max_attempt_charge: allocation.max_attempt_charge,
            input_token_rate: allocation.input_token_rate,
            output_token_rate: allocation.output_token_rate,
            declared_provider_overshoot: allocation.declared_provider_overshoot,
            revoked: allocation.revoked,
        }
    }
}

pub enum ReconciliationWrite {
    Accepted,
    Conflict,
    NotFound,
}

pub async fn reconcile_attempt_usage(
    pool: &PgPool,
    application_id: ApplicationId,
    tenant_id: &str,
    run_id: RunId,
    evidence: &ReconcileAttemptUsage,
) -> Result<ReconciliationWrite, StoreError> {
    if !evidence.is_valid() {
        return Ok(ReconciliationWrite::Conflict);
    }
    let result: String = query_scalar(
        "SELECT CASE WHEN EXISTS (
             SELECT FROM credit_reservation c
             WHERE (c.application_id,c.tenant_id,c.run_id)=($1,$2,$3)
               AND (c.workflow_id IS NOT NULL OR EXISTS (
                   SELECT FROM session s WHERE (s.application_id,s.id)=(c.application_id,c.session_id)
                     AND s.split_owner_node_id IS NOT NULL)))
                THEN 'not_found' ELSE record_credit_usage($1, $2, $3, $4, $5, $6, $7, $8, true, $9, $10, $11, true) END",
    )
    .bind(application_id.0)
    .bind(tenant_id)
    .bind(run_id.0)
    .bind(evidence.attempt_id.0)
    .bind(evidence.allocation_revision)
    .bind(evidence.basis.as_str())
    .bind(evidence.epoch)
    .bind(evidence.source_sequence)
    .bind(evidence.input_tokens)
    .bind(evidence.output_tokens)
    .bind(evidence.complete.unwrap_or(false))
    .fetch_one(pool)
    .await?;
    match result.as_str() {
        "applied" | "replayed" => Ok(ReconciliationWrite::Accepted),
        "conflict" => Ok(ReconciliationWrite::Conflict),
        "not_found" => Ok(ReconciliationWrite::NotFound),
        _ => Err(StoreError::Query(sqlx::Error::Protocol(
            "unexpected credit reconciliation result".into(),
        ))),
    }
}

pub async fn lock_current_credit_budget(
    tx: &mut Transaction<'_, Postgres>,
    application_id: ApplicationId,
    tenant_id: &str,
    period_start: Option<NaiveDate>,
) -> Result<Option<CreditBudget>, StoreError> {
    let latest = query_as::<_, (i64, i64, NaiveDate)>(
        "SELECT revision, ceiling, COALESCE($3::date, credit_period_start())
         FROM credit_allocation WHERE application_id = $1::uuid AND tenant_id = $2::text
         ORDER BY revision DESC LIMIT 1",
    )
    .bind(application_id.0)
    .bind(tenant_id)
    .bind(period_start)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((revision, ceiling, period_start)) = latest else {
        return Ok(None);
    };
    query(
        "INSERT INTO credit_budget (application_id, tenant_id, period_start, allocation_revision, ceiling)
         VALUES ($1::uuid, $2::text, $3::date, $4::bigint, $5::bigint)
         ON CONFLICT (application_id, tenant_id, period_start) DO NOTHING",
    )
    .bind(application_id.0)
    .bind(tenant_id)
    .bind(period_start)
    .bind(revision)
    .bind(ceiling)
    .execute(&mut **tx)
    .await?;
    Ok(Some(query_as(
        "SELECT b.period_start, (b.period_start + interval '1 month') AT TIME ZONE 'UTC' AS resets_at,
                a.revision, b.ceiling, a.max_attempt_charge, a.input_token_rate, a.output_token_rate,
                a.declared_provider_overshoot, (SELECT revoked FROM credit_allocation
                    WHERE application_id = $1 AND tenant_id = $2 ORDER BY revision DESC LIMIT 1) AS revoked,
                b.held, b.committed
         FROM credit_budget b JOIN credit_allocation a
           ON (a.application_id, a.tenant_id, a.revision) = (b.application_id, b.tenant_id, b.allocation_revision)
         WHERE b.application_id = $1::uuid AND b.tenant_id = $2::text AND b.period_start = $3::date
         FOR NO KEY UPDATE OF b",
    )
    .bind(application_id.0)
    .bind(tenant_id)
    .bind(period_start)
    .fetch_one(&mut **tx)
    .await?))
}

pub(crate) async fn reserve_workflow(
    tx: &mut Transaction<'_, Postgres>,
    scope: ActorScope<'_>,
    workflow: WorkflowId,
    chat_call: bool,
) -> Result<bool, StoreError> {
    let app = scope.application_id;
    let configured = query_scalar::<_, Option<i64>>(
        "SELECT workflow_credit_limit FROM application WHERE id = $1",
    )
    .bind(app.0)
    .fetch_one(&mut **tx)
    .await?;
    if configured.is_none() && !chat_call {
        query("UPDATE workflow SET requires_credit_root=false WHERE application_id=$1 AND id=$2")
            .bind(app.0)
            .bind(workflow.0)
            .execute(&mut **tx)
            .await?;
        return Ok(true);
    }
    let Some(budget) = lock_current_credit_budget(tx, app, scope.tenant_id, None).await? else {
        return Ok(true);
    };
    // A chat call always has a durable ceiling on metered tenants. The
    // parent's model charges remain separate from the child reservation.
    let limit = configured.unwrap_or(budget.allocation.max_attempt_charge);
    if budget.allocation.revoked
        || limit > budget.allocation.ceiling - budget.held - budget.committed
    {
        return Ok(false);
    }
    hold_root(tx, scope, workflow.0, &budget, limit).await?;
    Ok(true)
}

pub(crate) async fn hold_root(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    root: Uuid,
    budget: &CreditBudget,
    limit: i64,
) -> Result<(), StoreError> {
    let app = scope.application_id;
    query("WITH held AS (
             UPDATE credit_budget SET held = held + $4
             WHERE (application_id, tenant_id, period_start) = ($1, $2, $3)
             RETURNING application_id, tenant_id, period_start
           ) INSERT INTO workflow_credit_reservation (application_id, tenant_id, period_start, workflow_id, ceiling, remaining)
             SELECT application_id, tenant_id, period_start, $5, $4, $4 FROM held")
        .bind(app.0).bind(scope.tenant_id).bind(budget.period_start).bind(limit).bind(root)
        .execute(tx).await?;
    Ok(())
}

pub(crate) async fn reserve_credit(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    session_id: SessionId,
    run_id: RunId,
    budget: &CreditBudget,
    root: Option<WorkflowId>,
    team_child: bool,
) -> Result<(), StoreError> {
    query(
        "INSERT INTO credit_reservation (application_id, tenant_id, run_id, period_start,
                                         allocation_revision, session_id, actor_id, max_charge, workflow_credit_id, per_call_accounting)
         VALUES ($1::uuid, $2::text, $3::uuid, $4::date, $5::bigint, $6::uuid, $7::text, $8::bigint, $9, $10)",
    )
    .bind(scope.application_id.0)
    .bind(scope.tenant_id)
    .bind(run_id.0)
    .bind(budget.period_start)
    .bind(budget.allocation.revision)
    .bind(session_id.0)
    .bind(scope.actor_id)
    .bind(budget.allocation.max_attempt_charge)
    .bind(root.map(|id| id.0))
    .bind(team_child)
    .execute(&mut *tx)
    .await?;
    query(
        "INSERT INTO credit_entry (application_id, tenant_id, run_id, revision, kind, held_delta, committed_delta)
         VALUES ($1::uuid, $2::text, $3::uuid, 1, 'reserve', $4::bigint, 0)",
    )
    .bind(scope.application_id.0)
    .bind(scope.tenant_id)
    .bind(run_id.0)
    .bind(budget.allocation.max_attempt_charge)
    .execute(&mut *tx)
    .await?;
    // Admission requires a reserve entry. The root already holds the whole
    // team budget, so return the speculative share in the same transaction.
    // Like a deferred workflow sibling, bind the child on its first call.
    if team_child {
        query(
            "SELECT settle_credit_reservation(c,'released',0,0) FROM credit_reservation c
               WHERE (application_id,run_id)=($1,$2)",
        )
        .bind(scope.application_id.0)
        .bind(run_id.0)
        .execute(tx)
        .await?;
    }
    Ok(())
}

#[derive(Debug)]
pub struct AccountingRecord {
    pub run_id: RunId,
    pub status: String,
    pub attempt_id: Option<AttemptId>,
    pub revision: i64,
    pub allocation_revision: i64,
    pub held: i64,
    pub committed: i64,
    pub review_at: Option<DateTime<Utc>>,
    pub resets_at: DateTime<Utc>,
    pub declared_provider_overshoot: i64,
    pub observed_provider_overshoot: String,
}

#[derive(FromRow)]
struct AccountingRow {
    status: String,
    attempt_id: Option<Uuid>,
    revision: i64,
    allocation_revision: i64,
    held: i64,
    committed: i64,
    review_at: Option<DateTime<Utc>>,
    resets_at: DateTime<Utc>,
    declared_provider_overshoot: i64,
    observed_provider_overshoot: String,
}

pub async fn find_run_accounting(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run_id: RunId,
) -> Result<Option<AccountingRecord>, StoreError> {
    let row = query_as::<_, AccountingRow>(
        "SELECT p.status, r.attempt_id, r.revision, p.committed, p.held, p.review_at,
                p.allocation_revision,
                (p.period_start + interval '1 month') AT TIME ZONE 'UTC' AS resets_at,
                a.declared_provider_overshoot,
                p.observed_overshoot::text AS observed_provider_overshoot
         FROM credit_reservation r
         CROSS JOIN LATERAL project_run_credit(r) p
         JOIN credit_allocation a
           ON (a.application_id, a.tenant_id, a.revision) = (r.application_id, r.tenant_id, p.allocation_revision)
         WHERE r.application_id = $1::uuid AND r.tenant_id = $2::text AND r.run_id = $3::uuid AND r.actor_id = $4::text
           AND r.workflow_id IS NULL
           AND NOT EXISTS (SELECT FROM session s WHERE (s.application_id,s.id)=(r.application_id,r.session_id)
                           AND s.split_owner_node_id IS NOT NULL)
           AND (r.visible_until IS NULL OR r.visible_until > statement_timestamp())",
    )
    .bind(scope.application_id.0)
    .bind(scope.tenant_id)
    .bind(run_id.0)
    .bind(scope.actor_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| AccountingRecord {
        run_id,
        status: row.status,
        attempt_id: row.attempt_id.map(AttemptId),
        revision: row.revision,
        allocation_revision: row.allocation_revision,
        held: row.held,
        committed: row.committed,
        review_at: row.review_at,
        resets_at: row.resets_at,
        declared_provider_overshoot: row.declared_provider_overshoot,
        observed_provider_overshoot: row.observed_provider_overshoot,
    }))
}
