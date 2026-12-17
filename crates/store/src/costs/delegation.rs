use chrono::NaiveDate;
use sqlx::{PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::{CallCreditEstimate, ModelCall};
use crate::{StoreError, credits::lock_current_credit_budget, execution::RunFence};

#[derive(Debug)]
pub enum Reservation {
    Reserved(i64),
    Unmetered,
    SharedHold,
    Budget,
    Cancelled,
    Deadline,
    FenceLost,
}

#[derive(sqlx::FromRow)]
struct Parent {
    cancelled: bool,
    expired: bool,
    tenant_id: Option<String>,
    max_charge: Option<i64>,
    per_call_accounting: Option<bool>,
    root: Option<Uuid>,
    period: Option<NaiveDate>,
}

/// # Errors
/// Returns an error if PostgreSQL cannot reserve credit.
pub async fn reserve(pool: &PgPool, run: RunFence, id: Uuid) -> Result<Reservation, StoreError> {
    let mut tx = pool.begin().await?;
    let app = run.application_id.0;
    let Some(parent) = query_as::<_, Parent>(
        "SELECT r.cancel_requested_at IS NOT NULL AS cancelled,
                (r.execution_deadline_at <= clock_timestamp()) IS TRUE AS expired,
                c.tenant_id, c.max_charge, c.per_call_accounting, c.workflow_credit_id AS root,
                CASE WHEN c.workflow_credit_id IS NOT NULL THEN c.period_start END AS period
         FROM run r LEFT JOIN credit_reservation c ON (c.application_id,c.run_id) = (r.application_id,r.id)
         WHERE (r.application_id,r.id,r.fence) = ($1,$2,$3) AND r.status='running'
           AND r.lease_expires_at > clock_timestamp() FOR NO KEY UPDATE OF r",
    ).bind(app).bind(run.run_id.0).bind(run.fence).fetch_optional(&mut *tx).await? else {
        return Ok(Reservation::FenceLost);
    };
    if parent.cancelled {
        return Ok(Reservation::Cancelled);
    }
    if parent.expired {
        return Ok(Reservation::Deadline);
    }
    let Some(tenant) = parent.tenant_id else {
        return Ok(Reservation::Unmetered);
    };
    if parent.per_call_accounting == Some(false) {
        return Ok(Reservation::SharedHold);
    }
    let Some(budget) =
        lock_current_credit_budget(&mut tx, run.application_id, &tenant, parent.period).await?
    else {
        return Ok(Reservation::Budget);
    };
    if budget.allocation.revoked {
        return Ok(Reservation::Budget);
    }
    let amount = if let Some(root) = parent.root {
        query_scalar::<_, i64>("SELECT remaining FROM workflow_credit_reservation
             WHERE (application_id,tenant_id,workflow_id)=($1,$2,$3) AND NOT closed FOR NO KEY UPDATE")
            .bind(app).bind(&tenant).bind(root).fetch_optional(&mut *tx).await?.unwrap_or(0) / 2
    } else {
        let free = budget.allocation.ceiling - budget.held - budget.committed;
        (free / 2).min(parent.max_charge.unwrap_or(0))
    };
    if amount <= 0 {
        return Ok(Reservation::Budget);
    }
    let inserted = query("INSERT INTO delegation_credit
        (application_id,run_id,fence,delegation_id,tenant_id,period_start,workflow_id,ceiling,remaining)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8) ON CONFLICT DO NOTHING")
        .bind(app).bind(run.run_id.0).bind(run.fence).bind(id).bind(&tenant)
        .bind(budget.period_start).bind(parent.root).bind(amount).execute(&mut *tx).await?;
    if inserted.rows_affected() == 0 {
        return Ok(Reservation::Budget);
    }
    if let Some(root) = parent.root {
        query(
            "UPDATE workflow_credit_reservation SET remaining=remaining-$4
            WHERE (application_id,tenant_id,workflow_id)=($1,$2,$3)",
        )
        .bind(app)
        .bind(&tenant)
        .bind(root)
        .bind(amount)
        .execute(&mut *tx)
        .await?;
    } else {
        query("UPDATE credit_budget SET held=held+$4 WHERE (application_id,tenant_id,period_start)=($1,$2,$3)")
            .bind(app).bind(&tenant).bind(budget.period_start).bind(amount).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(Reservation::Reserved(amount))
}

/// # Errors
/// Returns an error if PostgreSQL cannot read the reservation.
pub async fn remaining(pool: &PgPool, run: RunFence, id: Uuid) -> Result<Option<i64>, StoreError> {
    Ok(query_scalar(
        "SELECT remaining FROM delegation_credit
        WHERE (application_id,run_id,fence,delegation_id)=($1,$2,$3,$4)
        UNION ALL SELECT refundable_attempt_credit(c) FROM credit_reservation c
        JOIN run r ON (r.application_id,r.id)=(c.application_id,c.run_id)
        WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND NOT c.per_call_accounting",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(id)
    .fetch_optional(pool)
    .await?)
}

/// # Errors
/// Returns an error if PostgreSQL cannot authorize the call.
pub async fn authorize(
    pool: &PgPool,
    run: RunFence,
    id: Uuid,
    model: &str,
    estimate: CallCreditEstimate,
) -> Result<ModelCall, StoreError> {
    super::authorize_call(
        pool,
        run,
        model,
        estimate,
        false,
        Some(id),
        super::Purpose::Delegate.into(),
    )
    .await
}

/// # Errors
/// Returns an error if PostgreSQL cannot return the unspent balance or total the calls.
pub async fn release(
    pool: &PgPool,
    run: RunFence,
    id: Uuid,
) -> Result<(i64, Option<String>), StoreError> {
    let mut tx = pool.begin().await?;
    crate::execution::lock_run_fence(&mut tx, run).await?;
    query("DELETE FROM delegation_credit WHERE (application_id,run_id,fence,delegation_id)=($1,$2,$3,$4)")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(id).execute(&mut *tx).await?;
    let cost = query_as("SELECT coalesce(sum(coalesce(h.committed,h.held,
            c.input_tokens::numeric*a.input_token_rate + c.output_tokens::numeric*a.output_token_rate)),0)::bigint,
            CASE WHEN count(c.cost_usd)=count(*) THEN coalesce(sum(c.cost_usd),0)::text END
        FROM operator_model_call c LEFT JOIN model_call_credit h ON (c.application_id,c.id)=(h.application_id,h.call_id)
        LEFT JOIN credit_reservation r ON (r.application_id,r.run_id)=(c.application_id,c.run_id) AND NOT r.per_call_accounting
        LEFT JOIN credit_allocation a ON (a.application_id,a.tenant_id,a.revision)=(r.application_id,r.tenant_id,r.allocation_revision)
        WHERE (c.application_id,c.run_id,c.delegation_id)=($1,$2,$3)")
        .bind(run.application_id.0).bind(run.run_id.0).bind(id).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(cost)
}
