use chrono::{DateTime, NaiveDate, Utc};
use sqlx::{Postgres, Transaction, query, query_scalar};
use uuid::Uuid;

use crate::{StoreError, credits::lock_current_credit_budget, execution::RunFence};

/// Prepared prompt size, effective output limit and the native search price bound.
#[derive(Clone, Copy)]
pub struct CallCreditEstimate {
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub search_microusd: i64,
}

pub(super) enum Authorization {
    Allowed { metered: bool },
    Deferred,
    Exhausted(DateTime<Utc>),
    SearchUnpriced,
}

async fn authorize_hold(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    delegated: Option<CallCreditEstimate>,
) -> Result<Authorization, StoreError> {
    let denied = query_scalar::<_,DateTime<Utc>>(
        "SELECT (credit_period_start() + interval '1 month') AT TIME ZONE 'UTC'
         FROM credit_reservation c JOIN credit_allocation a
           ON (a.application_id,a.tenant_id,a.revision)=(c.application_id,c.tenant_id,c.allocation_revision)
         WHERE (c.application_id,c.run_id)=($1,$2) AND (
            (c.workflow_id IS NOT NULL OR $3::bigint IS NOT NULL) AND
            (SELECT revoked FROM credit_allocation WHERE application_id=$1 AND tenant_id=c.tenant_id ORDER BY revision DESC LIMIT 1)
            OR $3::bigint::numeric*a.input_token_rate + $4::bigint::numeric*a.output_token_rate > refundable_attempt_credit(c))",
    ).bind(run.application_id.0).bind(run.run_id.0)
        .bind(delegated.as_ref().map(|estimate| estimate.input_tokens))
        .bind(delegated.as_ref().map(|estimate| estimate.output_tokens))
        .fetch_optional(&mut **tx).await?;
    Ok(denied.map_or(
        Authorization::Allowed { metered: false },
        Authorization::Exhausted,
    ))
}

#[expect(
    clippy::too_many_lines,
    reason = "The legacy hold exchange and per-call authorization share the tenant transaction"
)]
pub(super) async fn authorize(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    call: Uuid,
    estimate: CallCreditEstimate,
    delegation: Option<Uuid>,
) -> Result<Authorization, StoreError> {
    let (tenant, workflow, root, period): (String, Option<Uuid>, Option<Uuid>, Option<NaiveDate>) = sqlx::query_as(
        "SELECT c.tenant_id, r.workflow_id, r.workflow_credit_id, COALESCE(d.period_start, CASE WHEN r.workflow_credit_id IS NOT NULL THEN r.period_start END)
         FROM operator_model_call c LEFT JOIN credit_reservation r
           ON (r.application_id, r.run_id) = (c.application_id, c.run_id)
         LEFT JOIN delegation_credit d ON (d.application_id,d.run_id,d.delegation_id) = (c.application_id,c.run_id,$4)
         WHERE (c.application_id, c.id, c.run_id) = ($1, $2, $3)",
    )
    .bind(run.application_id.0)
    .bind(call)
    .bind(run.run_id.0)
    .bind(delegation)
    .fetch_one(&mut **tx)
    .await?;
    let legacy = legacy_reservation(tx, run, &tenant, call).await?;
    if let Some((period, true)) = legacy {
        // Take the old bucket before the current one, as settlement does for
        // calls spanning more than one period.
        query(
            "SELECT 1 FROM credit_budget
             WHERE (application_id, tenant_id, period_start) = ($1, $2, $3) FOR NO KEY UPDATE",
        )
        .bind(run.application_id.0)
        .bind(&tenant)
        .bind(period)
        .execute(&mut **tx)
        .await?;
    }
    let Some(budget) = lock_current_credit_budget(tx, run.application_id, &tenant, period).await?
    else {
        return Ok(Authorization::Allowed { metered: false });
    };
    // A job admitted before metering has no ceiling reserved in this
    // period. Require fresh admission instead of charging the tenant directly.
    if root.is_none()
        && query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM team_turn WHERE (application_id,run_id)=($1,$2))
                 OR EXISTS (SELECT FROM run r JOIN workflow w
                    ON (w.application_id,w.id)=(r.application_id,r.workflow_id)
                    WHERE (r.application_id,r.id)=($1,$2) AND w.requires_credit_root)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .fetch_one(&mut **tx)
        .await?
    {
        return Ok(Authorization::Exhausted(budget.resets_at));
    }
    if budget.allocation.revoked {
        return Ok(Authorization::Exhausted(budget.resets_at));
    }
    if matches!(legacy, Some((_, false))) {
        return authorize_hold(tx, run, delegation.map(|_| estimate)).await;
    }

    let price_per_million =
        if estimate.search_microusd > 0 && budget.allocation.output_token_rate > 0 {
            search_output_price(tx, run, call).await?
        } else {
            Some("1".to_owned())
        };
    let Some(price_per_million) = price_per_million else {
        return Ok(Authorization::SearchUnpriced);
    };

    if legacy.is_some() {
        query(
            "SELECT settle_credit_reservation(r, 'settled', 0, 0)
             FROM credit_reservation r WHERE (application_id, tenant_id, run_id) = ($1, $2, $3)",
        )
        .bind(run.application_id.0)
        .bind(&tenant)
        .bind(run.run_id.0)
        .execute(&mut **tx)
        .await?;
    }
    let admitted: bool = query_scalar(
        "WITH estimate AS (
            SELECT $6::bigint::numeric * a.input_token_rate + $7::bigint::numeric * a.output_token_rate
                     + ceiling($8::bigint::numeric * a.output_token_rate / $9::text::numeric) AS charge,
                   CASE WHEN $8::bigint > 0 THEN a.output_token_rate * 1000000::numeric / $9::text::numeric
                        ELSE 0 END AS conversion
            FROM credit_allocation a WHERE (application_id, tenant_id, revision) = ($1, $2, $5)
         ), delegated AS (
            UPDATE delegation_credit d SET remaining = d.remaining - estimate.charge::bigint FROM estimate
            WHERE (d.application_id,d.tenant_id,d.run_id,d.delegation_id,d.fence) = ($1,$2,$4,$13,$14)
              AND d.workflow_id IS NOT DISTINCT FROM $12 AND estimate.charge <= d.remaining
            RETURNING estimate.charge::bigint AS charge, estimate.conversion
         ), root AS (
            UPDATE workflow_credit_reservation w SET remaining = w.remaining - estimate.charge::bigint FROM estimate
            WHERE (w.application_id, w.tenant_id, w.workflow_id) = ($1, $2, $12) AND NOT w.closed
              AND $13::uuid IS NULL AND estimate.charge <= w.remaining
            RETURNING estimate.charge::bigint AS charge, estimate.conversion
         ), budget AS (
            UPDATE credit_budget b SET held = b.held + estimate.charge::bigint FROM estimate
            WHERE $13::uuid IS NULL AND $12::uuid IS NULL AND (b.application_id, b.tenant_id, b.period_start) = ($1, $2, $3)
              AND estimate.charge <= b.ceiling - b.held - b.committed
            RETURNING estimate.charge::bigint AS charge, estimate.conversion
         ), recorded AS (
            INSERT INTO model_call_credit
                (application_id, run_id, call_id, tenant_id, period_start, allocation_revision,
                 held, search_credits_per_usd, delegation_id)
            SELECT $1, $4, $10, $2, $3, $5, charge, conversion, $13 FROM (
                SELECT * FROM budget UNION ALL SELECT * FROM root UNION ALL SELECT * FROM delegated
            ) authorized
            RETURNING 1
          )
          INSERT INTO credit_reservation (application_id, run_id, tenant_id, period_start,
              allocation_revision, session_id, actor_id, attempt_id, max_charge, status,
              per_call_accounting, visible_until)
          SELECT r.application_id, r.id, s.tenant_id, $3, $5, s.id, s.actor_id, c.attempt_id,
                 $11, 'settled', true, clock_timestamp() + credit_review_window()
          FROM recorded
          JOIN operator_model_call c ON (c.application_id, c.id) = ($1, $10)
          JOIN run r ON (r.application_id, r.id) = (c.application_id, c.run_id)
          JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
          ON CONFLICT (application_id, run_id) DO UPDATE
          SET per_call_accounting = true, revision = credit_reservation.revision + 1,
              attempt_id = coalesce(credit_reservation.attempt_id, EXCLUDED.attempt_id),
              status = CASE WHEN credit_reservation.status='released' THEN 'settled' ELSE credit_reservation.status END
          RETURNING true",
    )
    .bind(run.application_id.0)
    .bind(&tenant)
    .bind(budget.period_start)
    .bind(run.run_id.0)
    .bind(budget.allocation.revision)
    .bind(estimate.input_tokens)
    .bind(estimate.output_tokens)
    .bind(estimate.search_microusd)
    .bind(price_per_million)
    .bind(call)
    .bind(budget.allocation.max_attempt_charge)
    .bind(root)
    .bind(delegation)
    .bind(run.fence)
    .fetch_optional(&mut **tx)
    .await?
    .unwrap_or(false);
    Ok(if admitted {
        Authorization::Allowed { metered: true }
    } else if let Some(workflow) = workflow
        && delegation.is_none()
        && defer_for_siblings(tx, run, workflow, &tenant, budget.period_start).await?
    {
        Authorization::Deferred
    } else {
        Authorization::Exhausted(budget.resets_at)
    })
}

// The tenant budget lock serializes this decision with admission and settlement.
// An unmeasured finished call is charged its entire hold at workflow settlement,
// so it cannot free credit. A delegated request can only use its own slice.
async fn defer_for_siblings(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    workflow: Uuid,
    tenant: &str,
    period: NaiveDate,
) -> Result<bool, StoreError> {
    let app = run.application_id.0;
    let held: bool = query_scalar(
        "SELECT EXISTS (
            SELECT FROM workflow_invocation i
            JOIN credit_reservation c ON (c.application_id,c.run_id)=(i.application_id,i.run_id)
            WHERE (i.application_id,i.workflow_id)=($1,$2) AND i.status='running' AND i.run_id<>$3
              AND c.tenant_id=$4 AND ((c.period_start=$5 AND refundable_attempt_credit(c)>0) OR EXISTS (
                  SELECT FROM model_call_credit h JOIN operator_model_call m
                    ON (m.application_id,m.id)=(h.application_id,h.call_id)
                  WHERE (h.application_id,h.run_id)=(i.application_id,i.run_id)
                    AND h.period_start=$5 AND h.held>0 AND h.committed IS NULL AND m.finished_at IS NULL
              ) OR EXISTS (
                  SELECT FROM delegation_credit d WHERE (d.application_id,d.run_id)=(i.application_id,i.run_id)
                    AND d.period_start=$5 AND d.remaining>0
              ))
        )",
    ).bind(app).bind(workflow).bind(run.run_id.0).bind(tenant).bind(period).fetch_one(&mut **tx).await?;
    if !held {
        return Ok(false);
    }

    // The caller may own the only worker/provider slot. Return speculative
    // holds of unclaimed siblings to the same workflow before waiting. They
    // keep their admission and bind the attempt at first per-call authorization.
    // Never wait on a sibling run while holding the tenant budget lock.
    let queued = sqlx::query_scalar::<_, Uuid>(
        "SELECT c.run_id FROM workflow_invocation i
         JOIN credit_reservation c ON (c.application_id,c.run_id)=(i.application_id,i.run_id)
         JOIN run r ON (r.application_id,r.id)=(i.application_id,i.run_id)
         WHERE (i.application_id,i.workflow_id)=($1,$2) AND i.status='running'
           AND c.tenant_id=$3 AND c.period_start=$4 AND c.status='reserved' AND r.status='queued'
         FOR NO KEY UPDATE OF r,c SKIP LOCKED",
    )
    .bind(app)
    .bind(workflow)
    .bind(tenant)
    .bind(period)
    .fetch_all(&mut **tx)
    .await?;
    if !queued.is_empty() {
        query(
            "SELECT settle_credit_reservation(c,'released',0,0) FROM credit_reservation c
               WHERE application_id=$1 AND run_id=ANY($2)",
        )
        .bind(app)
        .bind(&queued)
        .execute(&mut **tx)
        .await?;
    }
    // Keep the zero-charge exchange on deferral. Otherwise two large
    // requests can each retain the credit the other needs.
    query(
        "UPDATE credit_reservation SET per_call_accounting=true
         WHERE application_id=$1 AND (run_id=$2 OR run_id=ANY($3)) AND NOT per_call_accounting",
    )
    .bind(app)
    .bind(run.run_id.0)
    .bind(&queued)
    .execute(&mut **tx)
    .await?;
    Ok(true)
}

async fn legacy_reservation(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    tenant: &str,
    call: Uuid,
) -> Result<Option<(NaiveDate, bool)>, StoreError> {
    // The run fence serializes the first call with legacy accounting. Once an
    // old worker has reported cumulative usage, that run stays on its ledger.
    Ok(sqlx::query_as(
        "SELECT r.period_start, r.status = 'executing'
           AND NOT EXISTS (
               SELECT FROM operator_model_call c
               WHERE (c.application_id, c.run_id) = (r.application_id, r.run_id) AND c.id <> $4
           ) AND NOT EXISTS (
               SELECT FROM credit_observation o
               WHERE (o.application_id, o.tenant_id, o.run_id) = (r.application_id, r.tenant_id, r.run_id)
           )
         FROM credit_reservation r
         WHERE (r.application_id, r.tenant_id, r.run_id) = ($1, $2, $3) AND NOT r.per_call_accounting",
    )
    .bind(run.application_id.0)
    .bind(tenant)
    .bind(run.run_id.0)
    .bind(call)
    .fetch_optional(&mut **tx)
    .await?)
}

pub(crate) async fn search_output_price(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    call: Uuid,
) -> Result<Option<String>, StoreError> {
    // Convert separate search charges to credits using the call's output price.
    Ok(query_scalar(
        "SELECT min(price)::text FROM (
             SELECT p.output AS price FROM operator_model_price p
             JOIN operator_model_call c ON c.price_revision_id = p.id
             WHERE (c.application_id, c.id) = ($1, $2)
             UNION ALL
             SELECT (tier ->> 'output')::numeric FROM operator_model_call c
             CROSS JOIN LATERAL jsonb_array_elements(c.catalog_prices) AS tier
             WHERE (c.application_id, c.id) = ($1, $2)
         ) prices WHERE price > 0",
    )
    .bind(run.application_id.0)
    .bind(call)
    .fetch_one(&mut **tx)
    .await?)
}
