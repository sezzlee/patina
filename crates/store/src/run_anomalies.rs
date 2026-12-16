use patina_contracts::admin::AnomalyPolicies;
use patina_contracts::v1::{AnomalyAction as Action, RunAnomalyKind as Kind};
use patina_runtime::anomalies::{Baseline, RETRY_THRESHOLD, Sample};
use sqlx::{PgConnection, PgPool, query, query_as, types::Json};

use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
};

#[derive(sqlx::FromRow)]
struct Peer {
    matched: bool,
    active_ms: i64,
    cost: Option<i64>,
    credits: Option<i64>,
}

// Freeze outlier actions with the baseline for terminal checks made by
// the store after the worker returns. Old baselines have no overrides.
#[derive(serde::Serialize, serde::Deserialize)]
struct Thresholds {
    #[serde(flatten)]
    baseline: Baseline,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    policies: Option<AnomalyPolicies>,
}

pub(crate) async fn start(
    tx: &mut PgConnection,
    run: RunFence,
    model: Option<&str>,
    policies: Option<AnomalyPolicies>,
) -> Result<(), StoreError> {
    let inserted = query(
        "INSERT INTO run_metrics (application_id, run_id, profile_id, profile_revision, model, provider, subscription, active_since)
         SELECT r.application_id, r.id, s.profile_id, s.profile_revision, $4,
                coalesce(k.provider, subscription_cost_provider(sub.provider), 'openai'), a.subscription_account_id IS NOT NULL, a.started_at
         FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
         JOIN attempt a ON (a.run_id,a.fence)=(r.id,r.fence)
         LEFT JOIN provider_key k ON k.id=a.provider_key_id
         LEFT JOIN subscription_account sub ON sub.id=a.subscription_account_id
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)
           AND s.profile_id IS NOT NULL AND s.profile_revision IS NOT NULL
         ON CONFLICT DO NOTHING")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(model)
        .execute(&mut *tx).await?;
    if inserted.rows_affected() == 0 {
        return Ok(());
    }
    let peers = query_as::<_, Peer>(
        "SELECT (p.profile_revision=m.profile_revision AND p.model IS NOT DISTINCT FROM m.model
                 AND p.provider=m.provider AND p.subscription=m.subscription) AS matched,
                (extract(epoch FROM p.succeeded_at-p.active_since)*1000)::bigint AS active_ms,
                p.cost_microusd AS cost, p.credits
         FROM run_metrics m CROSS JOIN LATERAL (
            SELECT profile_revision, model, provider, subscription, succeeded_at, active_since, cost_microusd, credits
            FROM run_metrics
            WHERE (application_id,profile_id)=(m.application_id,m.profile_id)
              AND succeeded_at >= statement_timestamp()-interval '30 days'
            ORDER BY succeeded_at DESC, run_id DESC LIMIT 100
         ) p WHERE (m.application_id,m.run_id)=($1,$2)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .fetch_all(&mut *tx)
    .await?;
    let baseline = Baseline::from_peers(peers.into_iter().map(|p| {
        (
            p.matched,
            Sample {
                active_ms: p.active_ms,
                cost: p.cost,
                credits: p.credits,
            },
        )
    }));
    query("UPDATE run_metrics SET baseline=$3 WHERE (application_id,run_id)=($1,$2)")
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(Json(Thresholds { baseline, policies }))
        .execute(tx)
        .await?;
    Ok(())
}

// The caller validated the lease under the run lock. A second clock check could split a decision from its event.
pub(crate) async fn record(
    tx: &mut PgConnection,
    run: RunFence,
    kind: Kind,
    action: Action,
    step: i64,
) -> Result<(), StoreError> {
    query(
        "WITH noted AS (
        INSERT INTO run_anomaly (application_id, run_id, kind, action, first_seq, last_step)
        SELECT r.application_id, r.id, $4::jsonb->>'kind', $4->>'action', r.last_event_seq+1, $5
        FROM run r JOIN run_metrics m ON (m.application_id,m.run_id)=(r.application_id,r.id)
        WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)
          AND r.status='running' AND r.cancel_requested_at IS NULL
        ON CONFLICT (application_id,run_id,kind,action) DO UPDATE
          SET count=run_anomaly.count+1, last_step=excluded.last_step
          WHERE run_anomaly.last_step < excluded.last_step
        RETURNING first_seq, count
    ), advanced AS (
        UPDATE run SET last_event_seq=noted.first_seq, updated_at=clock_timestamp() FROM noted
        WHERE (application_id,id,fence)=($1,$2,$3) AND noted.count=1
        RETURNING last_event_seq
    ) INSERT INTO run_event(application_id,run_id,seq,type,payload)
      SELECT $1,$2,last_event_seq,'anomaly.detected',$4 FROM advanced",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(serde_json::json!({"kind":kind,"action":action,"step":step}))
    .bind(step)
    .execute(tx)
    .await?;
    Ok(())
}

pub enum CallClose {
    RateLimited(u32),
    Completed(u32),
    Auxiliary,
}

pub async fn model_closed(
    pool: &PgPool,
    run: RunFence,
    close: CallClose,
    retry_action: Action,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let mut stopped = false;
    if let CallClose::RateLimited(step) | CallClose::Completed(step) = close {
        let previous: Option<i32> = sqlx::query_scalar(
            "UPDATE run_metrics m SET step=$4,
                 rate_limits=CASE WHEN $5 THEN (CASE WHEN step=$4 THEN rate_limits ELSE 0 END)+1 ELSE 0 END
             FROM run r WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)
               AND (m.application_id,m.run_id)=(r.application_id,r.id)
               AND r.status='running' AND r.lease_expires_at>clock_timestamp()
             RETURNING CASE WHEN old.step=$4 THEN old.rate_limits ELSE 0 END")
            .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(i64::from(step))
            .bind(matches!(close, CallClose::RateLimited(_))).fetch_optional(&mut *tx).await?;
        if previous == Some(RETRY_THRESHOLD) {
            stopped = matches!(retry_action, Action::Stop);
            record(
                &mut tx,
                run,
                Kind::RetryStorm,
                retry_action,
                i64::from(step),
            )
            .await?;
        }
    }
    stopped |= evaluate(&mut tx, run, None, false).await?;
    tx.commit().await?;
    Ok(stopped)
}

#[derive(sqlx::FromRow)]
struct Reading {
    baseline: Json<Thresholds>,
    step: i64,
    active_ms: i64,
    cost: Option<i64>,
    credits: Option<i64>,
    calls: i64,
}

pub(crate) async fn evaluate(
    tx: &mut PgConnection,
    run: RunFence,
    step: Option<i64>,
    finishing: bool,
) -> Result<bool, StoreError> {
    let Some(reading) = query_as::<_, Reading>(
        "SELECT m.baseline, m.step,
                (extract(epoch FROM statement_timestamp()-m.active_since)*1000)::bigint AS active_ms,
                totals.cost, totals.credits, totals.calls
         FROM run_metrics m JOIN run r ON (r.application_id,r.id)=(m.application_id,m.run_id)
         CROSS JOIN LATERAL (
            SELECT count(*) FILTER (WHERE c.finished_at IS NOT NULL) AS calls,
              CASE WHEN bool_and(c.cost_usd IS NOT NULL AND c.finished_at IS NOT NULL AND NOT c.abandoned
                    AND (coalesce(c.web_search_requests,0)=0 OR c.web_search_cost_usd IS NOT NULL))
                   THEN (sum(c.cost_usd)*1000000)::bigint END AS cost,
              CASE WHEN bool_and(h.committed IS NOT NULL AND NOT h.estimated)
                   THEN sum(h.committed)::bigint END AS credits
            FROM operator_model_call c LEFT JOIN model_call_credit h
              ON (h.application_id,h.call_id)=(c.application_id,c.id)
            WHERE (c.application_id,c.run_id)=(m.application_id,m.run_id)
              AND c.delegation_id IS NULL AND c.credential_kind='api_key'
              AND ($4 OR m.baseline ? 'cost' OR m.baseline ? 'burn')
         ) totals
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running'
           AND r.lease_expires_at>clock_timestamp() AND ($4 OR m.baseline ?| ARRAY['cost','burn','duration'])")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(finishing)
        .fetch_optional(&mut *tx).await? else { return Ok(false) };
    let sample = Sample {
        active_ms: reading.active_ms,
        cost: reading.cost,
        credits: reading.credits,
    };
    let mut stopped = false;
    let policy = reading.baseline.policies.unwrap_or_default();
    for kind in reading.baseline.baseline.outliers(sample, reading.calls) {
        let action = match kind {
            Kind::CostOutlier => policy.cost_outlier,
            Kind::DurationOutlier => policy.duration_outlier,
            Kind::BudgetBurnRate => policy.budget_burn_rate,
            _ => None,
        }
        .unwrap_or(Action::Report);
        stopped |= matches!(action, Action::Stop);
        record(tx, run, kind, action, step.unwrap_or(reading.step)).await?;
    }
    if finishing {
        query("UPDATE run_metrics SET cost_microusd=$3, credits=$4 WHERE (application_id,run_id)=($1,$2)")
            .bind(run.application_id.0).bind(run.run_id.0).bind(reading.cost).bind(reading.credits)
            .execute(tx).await?;
    }
    Ok(stopped)
}
