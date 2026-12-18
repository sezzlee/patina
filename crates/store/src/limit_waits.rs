//! A limit parks at a committed model boundary. Unlike input waits there is
//! no tool to complete, so replay uses the request in `run_step` directly.
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId,
    v1::{LimitReason, LimitWait, ResumeRunRequest},
};
use sqlx::{PgPool, Postgres, Transaction, query, query_as, query_scalar, types::Json};
use uuid::Uuid;

use crate::{
    StoreError,
    execution::RunFence,
    ledger::{Guard, Outcome, Transition, Wait},
    mcp_tasks::{self, Parked},
    sessions::ActorScope,
};

pub async fn park(
    pool: &PgPool,
    run: RunFence,
    reason: LimitReason,
    reset: Option<DateTime<Utc>>,
) -> Result<Parked, StoreError> {
    let mut tx = pool.begin().await?;
    let app = run.application_id;
    let id = run.run_id;
    let guard = Guard::for_fence(&mut tx, run).await?;
    let check =
        mcp_tasks::lock_for_park(&mut tx, run, None, None, Uuid::nil(), false, true).await?;
    if check != Parked::Parked {
        return Ok(check);
    }
    let limit = LimitWait {
        reason,
        resets_at: reset.map(|time| time.to_rfc3339()),
    };
    let retry = reset.filter(|_| {
        matches!(
            reason,
            LimitReason::SubscriptionWindow | LimitReason::RateLimit
        )
    });
    let scope = if reason == LimitReason::ProviderCredit {
        query_scalar::<_, Uuid>(
            "UPDATE provider_limit_scope l SET credit_exhausted_at=clock_timestamp()
           FROM provider_run_permit p JOIN provider_credential_limit c ON c.scope_id=p.scope_id
           WHERE (p.application_id,p.run_id,p.fence)=($1,$2,$3) AND l.id=p.scope_id
           RETURNING l.id",
        )
        .bind(app.0)
        .bind(id.0)
        .bind(run.fence)
        .fetch_optional(&mut *tx)
        .await?
    } else {
        None
    };
    let updated = query(
        "UPDATE run SET limit_wait=$4,limit_wait_at=clock_timestamp(),limit_retry_at=$5,
                 exhausted_scope=$6,retry_provider=false,limit_continuation=true,
                 delegated_provider_credit=CASE
                    WHEN $4::jsonb->>'reason'='provider_credit' THEN NULL
                    ELSE delegated_provider_credit END
               WHERE (application_id,id,fence)=($1,$2,$3)
                 AND NOT step_mutation_pending AND NOT ledger_unresumable",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(run.fence)
    .bind(Json(&limit))
    .bind(retry)
    .bind(scope)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Ok(Parked::Refused);
    }
    if !crate::run_inputs::pause(&mut tx, run, None).await? {
        return Ok(Parked::DeadlineExceeded);
    }
    let (seq, generation): (i32, Uuid) = query_as(
        "UPDATE run SET status='waiting_mcp_task',lease_owner=NULL,lease_expires_at=NULL,
        updated_at=clock_timestamp(),last_event_seq=last_event_seq+1
        WHERE (application_id,id,fence)=($1,$2,$3) RETURNING last_event_seq,wait_generation",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(run.fence)
    .fetch_one(&mut *tx)
    .await?;
    if let Some(guard) = guard
        && guard
            .apply(
                &mut tx,
                Transition::Park {
                    fence: i64::from(run.fence),
                    generation,
                    wait: Wait::Limit { retry_at: retry },
                },
            )
            .await?
            != Outcome::Applied(())
    {
        return Ok(Parked::DeadlineExceeded);
    }
    mcp_tasks::end_attempt(&mut tx, run).await?;
    query(
        "INSERT INTO run_event(application_id,run_id,seq,type,payload)
           VALUES ($1,$2,$3,'status.changed',$4)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(seq)
    .bind(serde_json::json!({"status":"waiting","waitReason":"limit","limit":limit}))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Parked::Parked)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Resume {
    Accepted,
    Replayed,
    NotFound,
    Conflict,
    IdempotencyConflict,
    InvalidDelta,
    InsufficientCredit,
}

#[derive(sqlx::FromRow)]
struct Waiting {
    generation: Uuid,
    info: Json<LimitWait>,
    root: Option<Uuid>,
    workflow: Option<Uuid>,
    expired: bool,
    ready: bool,
    exhausted_scope: Option<Uuid>,
}

async fn locked(
    tx: &mut Transaction<'_, Postgres>,
    app: ApplicationId,
    id: RunId,
) -> Result<Option<Waiting>, StoreError> {
    mcp_tasks::lock_input_workflow(tx, app, id).await?;
    Ok(query_as(
        "SELECT r.wait_generation AS generation,r.limit_wait AS info,
               CASE WHEN r.execution_node_id IS NOT NULL THEN r.execution_root_id END AS root,
        c.workflow_credit_id AS workflow, r.exhausted_scope,
        r.limit_wait_at + make_interval(hours=>a.attention_timeout_hours)
            <=clock_timestamp() AS expired,
        coalesce(r.limit_retry_at<=clock_timestamp(),false) AS ready
        FROM run r JOIN application a ON a.id=r.application_id LEFT JOIN credit_reservation c
           ON (c.application_id,c.run_id)=(r.application_id,r.id)
        WHERE (r.application_id,r.id)=($1,$2) AND r.status='waiting_mcp_task'
          AND r.limit_wait IS NOT NULL
        AND r.cancel_requested_at IS NULL FOR NO KEY UPDATE OF r",
    )
    .bind(app.0)
    .bind(id.0)
    .fetch_optional(&mut **tx)
    .await?)
}

pub async fn resume(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: RunId,
    key: &str,
    body: ResumeRunRequest,
) -> Result<Resume, StoreError> {
    let app = scope.application_id;
    let mut tx = pool.begin().await?;
    if !query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT FROM run r
         JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
        WHERE (r.application_id,r.id,s.tenant_id,s.actor_id)=($1,$2,$3,$4))",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_one(&mut *tx)
    .await?
    {
        return Ok(Resume::NotFound);
    }
    let guard = Guard::lock(&mut tx, app, id).await?;
    let waiting = locked(&mut tx, app, id).await?;
    // Lock before checking the receipt, including when a concurrent resume
    // has already changed the status and the locking SELECT returned no row.
    if let Some(same) = query_scalar::<_, bool>(
        "SELECT request=$4 FROM run_resume
           WHERE (application_id,run_id,idempotency_key)=($1,$2,$3)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(key)
    .bind(Json(body))
    .fetch_optional(&mut *tx)
    .await?
    {
        return Ok(if same {
            Resume::Replayed
        } else {
            Resume::IdempotencyConflict
        });
    }
    let Some(wait) = waiting.filter(|w| !w.expired) else {
        return Ok(Resume::Conflict);
    };
    if body
        .extra_credit
        .is_some_and(|n| !(1..=1_000_000_000_000).contains(&n))
        || body.extra_model_calls.is_some_and(|n| n <= 0)
        || (wait.info.reason == LimitReason::ModelCalls && body.extra_model_calls.is_none())
        || (wait.info.reason == LimitReason::Credit
            && body.extra_credit.is_none()
            && (wait.root.is_some() || wait.workflow.is_some()))
        || (body.extra_credit.is_some() && wait.root.is_none() && wait.workflow.is_none())
    {
        return Ok(Resume::InvalidDelta);
    }
    if !grant(&mut tx, scope, id, &wait, body).await? {
        return Ok(Resume::InsufficientCredit);
    }
    if let Some(scope) = wait.exhausted_scope {
        query("UPDATE provider_limit_scope SET credit_exhausted_at=NULL WHERE id=$1")
            .bind(scope)
            .execute(&mut *tx)
            .await?;
    }
    if !wake(&mut tx, app, id, guard, &wait, true).await? {
        return Ok(Resume::Conflict);
    }
    query(
        "INSERT INTO run_resume(application_id,run_id,idempotency_key,request)
           VALUES ($1,$2,$3,$4)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(key)
    .bind(Json(body))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Resume::Accepted)
}

async fn hold_credit(
    tx: &mut Transaction<'_, Postgres>,
    scope: ActorScope<'_>,
    wait: &Waiting,
    credit: i64,
) -> Result<bool, StoreError> {
    let app = scope.application_id.0;
    let period: Option<chrono::NaiveDate> = query_scalar(
        "SELECT period_start FROM execution_root
               WHERE (application_id,id,tenant_id)=($1,$2,$4)
           UNION ALL SELECT period_start FROM workflow_credit_reservation
                WHERE (application_id,workflow_id,tenant_id)=($1,$3,$4) AND NOT closed",
    )
    .bind(app)
    .bind(wait.root)
    .bind(wait.workflow)
    .bind(scope.tenant_id)
    .fetch_one(&mut **tx)
    .await?;
    if let Some(period) = period {
        let held = query(
            "UPDATE credit_budget SET held=held+$4
                WHERE (application_id,tenant_id,period_start)=($1,$2,$3)
                AND ceiling-held-committed >= $4 AND NOT (SELECT revoked FROM credit_allocation
                     WHERE application_id=$1 AND tenant_id=$2 ORDER BY revision DESC LIMIT 1)",
        )
        .bind(app)
        .bind(scope.tenant_id)
        .bind(period)
        .bind(credit)
        .execute(&mut **tx)
        .await?;
        if held.rows_affected() != 1 {
            return Ok(false);
        }
    }
    if let Some(workflow) = wait.workflow
        && query(
            "UPDATE workflow_credit_reservation SET remaining=remaining+$3,ceiling=ceiling+$3
                WHERE (application_id,workflow_id)=($1,$2) AND NOT closed",
        )
        .bind(app)
        .bind(workflow)
        .bind(credit)
        .execute(&mut **tx)
        .await?
        .rows_affected()
            != 1
    {
        return Ok(false);
    }
    Ok(true)
}

async fn grant(
    tx: &mut Transaction<'_, Postgres>,
    scope: ActorScope<'_>,
    id: RunId,
    wait: &Waiting,
    body: ResumeRunRequest,
) -> Result<bool, StoreError> {
    let app = scope.application_id.0;
    let credit = body.extra_credit.unwrap_or(0);
    let calls = i64::from(body.extra_model_calls.unwrap_or(0));
    if credit > 0 && !hold_credit(tx, scope, wait, credit).await? {
        return Ok(false);
    }
    if let Some(root) = wait.root {
        // An absent dimension is unlimited. Resume only extends existing caps.
        let expected: i64 = query_scalar(
            "SELECT count(*) FROM execution_allocation
            WHERE (application_id,root_id,node_id)=($1,$2,$2)
            AND (($3::bigint>0 AND dimension='credit') OR
                 ($4::bigint>0 AND dimension IN ('model_attempts','model_turns')))",
        )
        .bind(app)
        .bind(root)
        .bind(credit)
        .bind(calls)
        .fetch_one(&mut **tx)
        .await?;
        let changed = query(
            "UPDATE execution_allocation a
                SET ceiling=ceiling+d.n,granted=granted+d.n,free=free+d.n,
                resume_grant=resume_grant+d.n,revision=revision+1
             FROM (VALUES ('credit',$3::bigint),
                     ('model_attempts',$4::bigint),('model_turns',$4::bigint)) d(kind,n)
             WHERE (application_id,root_id,node_id)=($1,$2,$2) AND dimension=d.kind AND d.n>0
                AND ceiling<=CASE WHEN d.kind='credit' THEN 9223372036854775807
                                  ELSE 2147483647 END-d.n",
        )
        .bind(app)
        .bind(root)
        .bind(credit)
        .bind(calls)
        .execute(&mut **tx)
        .await?;
        if changed.rows_affected() != expected.unsigned_abs() {
            return Ok(false);
        }
        if credit > 0 {
            query(
                "UPDATE credit_reservation SET max_charge=max_charge+$3
                WHERE (application_id,run_id)=($1,$2)",
            )
            .bind(app)
            .bind(id.0)
            .bind(credit)
            .execute(&mut **tx)
            .await?;
        }
    }
    if calls > 0 {
        query(
            "UPDATE run SET extra_model_calls=extra_model_calls+$3
                WHERE (application_id,id)=($1,$2)",
        )
        .bind(app)
        .bind(id.0)
        .bind(calls)
        .execute(&mut **tx)
        .await?;
    }
    Ok(true)
}

async fn wake(
    tx: &mut Transaction<'_, Postgres>,
    app: ApplicationId,
    id: RunId,
    guard: Option<Guard>,
    wait: &Waiting,
    manual: bool,
) -> Result<bool, StoreError> {
    if let Some(guard) = guard
        && guard
            .apply(
                tx,
                Transition::Wake {
                    generation: wait.generation,
                },
            )
            .await?
            != Outcome::Applied(())
    {
        return Ok(false);
    }
    let probe = manual
        && matches!(
            wait.info.reason,
            LimitReason::RateLimit | LimitReason::SubscriptionWindow | LimitReason::ProviderCredit
        );
    query(
        "UPDATE run SET
        execution_deadline_at=clock_timestamp()+nullif(paused_budget,interval '0'),
        paused_budget=NULL,
        wait_generation=NULL,limit_wait=NULL,limit_wait_at=NULL,limit_retry_at=NULL,
        exhausted_scope=NULL,retry_provider=$3
        WHERE (application_id,id)=($1,$2)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(probe)
    .execute(&mut **tx)
    .await?;
    query(
        "DELETE FROM run_control WHERE (application_id,run_id)=($1,$2)
           AND kind='credit_allowance_exhausted'",
    )
    .bind(app.0)
    .bind(id.0)
    .execute(&mut **tx)
    .await?;
    mcp_tasks::wake(tx, app, id).await?;
    Ok(true)
}

pub async fn maintain(
    pool: &PgPool,
    app: Option<ApplicationId>,
    limit: u32,
) -> Result<u64, StoreError> {
    let due: Vec<(Uuid, Uuid)> = query_as(
        "SELECT r.application_id,r.id FROM run r
         JOIN application a ON a.id=r.application_id
         WHERE ($1::uuid IS NULL OR r.application_id=$1) AND r.execution_policy_version=ANY($2)
          AND r.status='waiting_mcp_task'
          AND r.limit_wait IS NOT NULL AND r.cancel_requested_at IS NULL
          AND (r.limit_retry_at<=statement_timestamp() OR
            r.limit_wait_at+make_interval(hours=>a.attention_timeout_hours)
             <=statement_timestamp())
         ORDER BY r.limit_wait_at,r.application_id,r.id LIMIT $3",
    )
    .bind(app.map(|a| a.0))
    .bind(crate::execution::MAINTENANCE_POLICIES)
    .bind(i64::from(limit))
    .fetch_all(pool)
    .await?;
    let mut count = 0;
    for (app, id) in due {
        let (app, id) = (ApplicationId(app), RunId(id));
        let mut tx = pool.begin().await?;
        let guard = Guard::lock(&mut tx, app, id).await?;
        let Some(wait) = locked(&mut tx, app, id).await? else {
            continue;
        };
        if wait.expired {
            query(
                "WITH expired AS (
                 UPDATE run SET status='failed',failure_code='limit_wait_expired',
                    failure_message='The limit wait expired.',
                    paused_budget=NULL,wait_generation=NULL,
                    finished_at=now(),updated_at=now(),last_event_seq=last_event_seq+1
                 WHERE (application_id,id)=($1,$2)
                 RETURNING application_id,id,last_event_seq,failure_code,failure_message)
                 INSERT INTO run_event(application_id,run_id,seq,type,payload)
                 SELECT application_id,id,last_event_seq,'run.failed',
                    jsonb_build_object('failure',
                        jsonb_build_object('code',failure_code,'message',failure_message))
                 FROM expired",
            )
            .bind(app.0)
            .bind(id.0)
            .execute(&mut *tx)
            .await?;
            if let Some(guard) = guard {
                guard.retire(&mut tx).await?;
            }
        } else if !wait.ready || !wake(&mut tx, app, id, guard, &wait, false).await? {
            continue;
        }
        tx.commit().await?;
        count += 1;
    }
    Ok(count)
}
