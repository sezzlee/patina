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
    ledger::{Guard, Outcome, PoolState, Transition, Wait},
    mcp_tasks::{self, Parked},
    sessions::ActorScope,
};

pub async fn park(
    pool: &PgPool,
    run: RunFence,
    reason: LimitReason,
    reset: Option<DateTime<Utc>>,
) -> Result<Parked, StoreError> {
    park_with_history(pool, run, reason, reset, None).await
}

pub async fn park_with_history(
    pool: &PgPool,
    run: RunFence,
    reason: LimitReason,
    reset: Option<DateTime<Utc>>,
    partial: Option<&crate::session_history::PartialTurn>,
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
    let updated = query(
        "UPDATE run SET limit_wait=$4,limit_wait_at=clock_timestamp(),limit_retry_at=$5,
                 retry_provider=false,limit_continuation=true,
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
    if let Some(guard) = &guard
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
    // Another worker can resume the root while this worker saves its
    // workspace. In that case queue the saved continuation immediately.
    if matches!(reason, LimitReason::Usd | LimitReason::ApplicationBudget)
        && guard
            .as_ref()
            .is_some_and(|g| g.shared() && g.spend_limit().is_none())
    {
        let guard = Guard::for_fence(&mut tx, run).await?;
        let wait = locked(&mut tx, app, id)
            .await?
            .ok_or(StoreError::LedgerInvariant)?;
        if !wake(&mut tx, app, id, guard, &wait, false).await? {
            return Ok(Parked::DeadlineExceeded);
        }
    }
    if let Some(partial) = partial {
        partial.stage(&mut tx, run).await?;
    }
    tx.commit().await?;
    Ok(Parked::Parked)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Resume {
    Accepted,
    Replayed,
    WaitingOnUsd { replayed: bool },
    NotFound,
    Conflict,
    OperatorRequired,
    IdempotencyConflict,
    InvalidDelta,
}

impl Resume {
    fn receipt(same: bool, waiting_on_usd: bool) -> Self {
        if !same {
            Self::IdempotencyConflict
        } else if waiting_on_usd {
            Self::WaitingOnUsd { replayed: true }
        } else {
            Self::Replayed
        }
    }
}

#[derive(sqlx::FromRow)]
struct Waiting {
    generation: Uuid,
    info: Json<LimitWait>,
    root: Option<Uuid>,
    expired: bool,
    ready: bool,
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
        r.limit_wait_at + make_interval(hours=>a.attention_timeout_hours)
            <=clock_timestamp() AS expired,
        (coalesce(r.limit_retry_at<=clock_timestamp(),false) OR spend_wait_changed(r.application_id,r.execution_root_id,r.limit_wait->>'reason')) AS ready
        FROM run r JOIN application a ON a.id=r.application_id
        WHERE (r.application_id,r.id)=($1,$2) AND r.status='waiting_mcp_task'
          AND r.limit_wait IS NOT NULL
        AND r.cancel_requested_at IS NULL FOR NO KEY UPDATE OF r",
    )
    .bind(app.0)
    .bind(id.0)
    .fetch_optional(&mut **tx)
    .await?)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Authority {
    Application,
    Operator,
}

// Format 1 has no USD ceiling. Its stored holds remain amendable only
// through the legacy store interface, outside the HTTP contract.
#[derive(Clone, Copy, serde::Serialize)]
#[serde(untagged)]
pub enum Amendment {
    Limits(ResumeRunRequest),
    LegacyUnits(i64),
}

impl From<ResumeRunRequest> for Amendment {
    fn from(value: ResumeRunRequest) -> Self {
        Self::Limits(value)
    }
}

pub async fn resume(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: RunId,
    key: &str,
    body: impl Into<Amendment>,
) -> Result<Resume, StoreError> {
    resume_with_authority(pool, scope, id, key, body, Authority::Application).await
}

/// Workflow drivers have no run or local provider wait. Only the root
/// workflow id can amend its pool, never an invocation or a nested workflow.
pub async fn resume_workflow_root(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: patina_contracts::WorkflowId,
    key: &str,
    body: ResumeRunRequest,
) -> Result<Resume, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = Guard::workflow_root(&mut tx, scope, id).await? else {
        return Ok(Resume::NotFound);
    };
    if let Some((same, waiting)) = query_as::<_, (bool, bool)>(
        "SELECT request=$4,waiting_on_usd FROM execution_resume
             WHERE (application_id,root_id,idempotency_key)=($1,$2,$3)",
    )
    .bind(scope.application_id.0)
    .bind(id.0)
    .bind(key)
    .bind(Json(body))
    .fetch_optional(&mut *tx)
    .await?
    {
        return Ok(Resume::receipt(same, waiting));
    }
    if guard.root_stopped() {
        return Ok(Resume::Conflict);
    }
    let blocked = PoolWait::load(&mut tx, Some(&guard)).await?;
    if !blocked.any() {
        return Ok(Resume::Conflict);
    }
    if !valid_deltas(body) || !blocked.addressed_by(body) {
        return Ok(Resume::InvalidDelta);
    }
    if !grant(&mut tx, scope, None, Some(id.0), body).await? {
        return Ok(Resume::InvalidDelta);
    }
    let outcome = match guard.resume_pool(&mut tx).await? {
        PoolState::Stopped => return Ok(Resume::Conflict),
        PoolState::WaitingOnUsd => Resume::WaitingOnUsd { replayed: false },
        PoolState::Ready => {
            blocked
                .wake(&mut tx, scope.application_id, id.0, body)
                .await?;
            query("UPDATE workflow SET due_at=least(due_at,clock_timestamp())
                 WHERE (application_id,execution_root_id)=($1,$2) AND status='running' AND cancel_requested_at IS NULL")
                .bind(scope.application_id.0).bind(id.0).execute(&mut *tx).await?;
            Resume::Accepted
        }
    };
    query("INSERT INTO execution_resume(application_id,root_id,idempotency_key,request,waiting_on_usd) VALUES ($1,$2,$3,$4,$5)")
        .bind(scope.application_id.0).bind(id.0).bind(key).bind(Json(body))
        .bind(matches!(outcome,Resume::WaitingOnUsd{..}))
        .execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(outcome)
}

fn valid_deltas(body: ResumeRunRequest) -> bool {
    body.extra_usd.is_none_or(|n| n.is_finite() && n > 0.0)
        && body.extra_model_calls.is_none_or(|n| n > 0)
}

pub async fn resume_with_authority(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: RunId,
    key: &str,
    amendment: impl Into<Amendment>,
    authority: Authority,
) -> Result<Resume, StoreError> {
    let amendment = amendment.into();
    let body = match amendment {
        Amendment::Limits(body) => body,
        Amendment::LegacyUnits(_) => ResumeRunRequest::default(),
    };
    let app = scope.application_id;
    let mut tx = pool.begin().await?;
    if !query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT FROM run r
         JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
        WHERE (r.application_id,r.id,s.tenant_id,s.actor_id)=($1,$2,$3,$4)
          AND ($5 OR s.split_owner_node_id IS NULL))",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(authority == Authority::Operator)
    .fetch_one(&mut *tx)
    .await?
    {
        return Ok(Resume::NotFound);
    }
    let guard = Guard::lock(&mut tx, app, id).await?;
    // A root may itself be waiting on a different limit. An allowance
    // amendment for descendants must leave that wait and its generation alone.
    let root_grant = guard.as_ref().is_some_and(|g| g.shared() && g.is_root())
        && (body.extra_usd.is_some() || body.extra_model_calls.is_some());
    let waiting = locked(&mut tx, app, id).await?.filter(|w| {
        !root_grant
            || w.info.reason == LimitReason::Usd
            || (w.info.reason == LimitReason::ModelCalls && body.extra_model_calls.is_some())
    });
    // Shared spend waits clear only when fresh measurements permit work.
    if authority == Authority::Application
        && waiting
            .as_ref()
            .is_some_and(|w| !matches!(w.info.reason, LimitReason::Usd | LimitReason::ModelCalls))
    {
        return Ok(Resume::OperatorRequired);
    }
    // Lock before checking the receipt, including when a concurrent resume
    // has already changed the status and the locking SELECT returned no row.
    if let Some((same, waiting)) = query_as::<_, (bool, bool)>(
        "SELECT request=$4,waiting_on_usd FROM run_resume
           WHERE (application_id,run_id,idempotency_key)=($1,$2,$3)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(key)
    .bind(Json(amendment))
    .fetch_optional(&mut *tx)
    .await?
    {
        return Ok(Resume::receipt(same, waiting));
    }
    if waiting
        .as_ref()
        .is_some_and(|w| matches!(w.info.reason, LimitReason::ApplicationBudget))
    {
        return Ok(Resume::Conflict);
    }
    let outcome = match amendment {
        Amendment::Limits(body) => {
            amend(&mut tx, scope, id, body, authority, guard, waiting).await?
        }
        Amendment::LegacyUnits(amount) => {
            legacy_resume(&mut tx, scope, id, guard, waiting, amount).await?
        }
    };
    if !matches!(outcome, Resume::Accepted | Resume::WaitingOnUsd { .. }) {
        return Ok(outcome);
    }
    query(
        "INSERT INTO run_resume(application_id,run_id,idempotency_key,request,waiting_on_usd)
           VALUES ($1,$2,$3,$4,$5)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(key)
    .bind(Json(amendment))
    .bind(matches!(outcome, Resume::WaitingOnUsd { .. }))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

async fn legacy_resume(
    tx: &mut Transaction<'_, Postgres>,
    scope: ActorScope<'_>,
    id: RunId,
    guard: Option<Guard>,
    waiting: Option<Waiting>,
    amount: i64,
) -> Result<Resume, StoreError> {
    let Some(wait) = waiting else {
        return Ok(Resume::Conflict);
    };
    if guard.as_ref().is_some_and(Guard::shared)
        || wait.expired
        || wait.info.reason != LimitReason::Usd
        || !(1..=1_000_000_000_000).contains(&amount)
    {
        return Ok(Resume::InvalidDelta);
    }
    let app = scope.application_id;
    let workflow: Option<Uuid> = query_scalar(
        "SELECT workflow_credit_id FROM credit_reservation WHERE (application_id,run_id)=($1,$2)",
    )
    .bind(app.0)
    .bind(id.0)
    .fetch_optional(&mut **tx)
    .await?
    .flatten();
    let Some(target) = wait.root.or(workflow) else {
        return Ok(Resume::Conflict);
    };
    let period:Option<chrono::NaiveDate>=query_scalar("SELECT period_start FROM execution_root WHERE (application_id,id)=($1,$2) AND ledger_format=1
        UNION ALL SELECT period_start FROM workflow_credit_reservation WHERE (application_id,workflow_id)=($1,$2) AND NOT closed")
        .bind(app.0).bind(target).fetch_one(&mut **tx).await?;
    if let Some(period)=period && query("UPDATE credit_budget SET held=held+$4
        WHERE (application_id,tenant_id,period_start)=($1,$2,$3) AND ceiling-held-committed >= $4
        AND NOT (SELECT revoked FROM credit_allocation WHERE application_id=$1 AND tenant_id=$2 ORDER BY revision DESC LIMIT 1)")
        .bind(app.0).bind(scope.tenant_id).bind(period).bind(amount).execute(&mut **tx).await?.rows_affected()!=1 {
        return Ok(Resume::InvalidDelta)
    }
    let sql = if wait.root.is_some() {
        query("UPDATE credit_reservation SET max_charge=max_charge+$3 WHERE (application_id,run_id)=($1,$2)").bind(app.0).bind(id.0).bind(amount).execute(&mut **tx).await?;
        "UPDATE execution_allocation SET ceiling=ceiling+$3,granted=granted+$3,free=free+$3,resume_grant=resume_grant+$3,revision=revision+1 WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'credit')"
    } else {
        "UPDATE workflow_credit_reservation SET remaining=remaining+$3,ceiling=ceiling+$3 WHERE (application_id,workflow_id)=($1,$2) AND NOT closed"
    };
    if query(sql)
        .bind(app.0)
        .bind(target)
        .bind(amount)
        .execute(&mut **tx)
        .await?
        .rows_affected()
        != 1
    {
        return Ok(Resume::Conflict);
    }
    query("DELETE FROM run_control WHERE (application_id,run_id)=($1,$2) AND kind='credit_allowance_exhausted'").bind(app.0).bind(id.0).execute(&mut **tx).await?;
    if wake(tx, app, id, guard, &wait, false).await? {
        Ok(Resume::Accepted)
    } else {
        Ok(Resume::Conflict)
    }
}

async fn amend(
    tx: &mut Transaction<'_, Postgres>,
    scope: ActorScope<'_>,
    id: RunId,
    body: ResumeRunRequest,
    authority: Authority,
    guard: Option<Guard>,
    waiting: Option<Waiting>,
) -> Result<Resume, StoreError> {
    let app = scope.application_id;
    let shared = guard.as_ref().filter(|g| g.shared());
    if shared.is_some_and(Guard::root_stopped) {
        return Ok(Resume::Conflict);
    }
    let child = shared.is_some_and(|g| !g.is_root());
    // The lead can be waiting for children or already finished when a
    // descendant reaches the USD ceiling. Its id still owns the amendment.
    let blocked = PoolWait::load(tx, shared).await?;
    if waiting.as_ref().is_some_and(|w| w.expired) || (!blocked.any() && waiting.is_none()) {
        return Ok(Resume::Conflict);
    }
    let reason = waiting.as_ref().map(|w| w.info.reason);
    if let Some(member) = shared.filter(|g| !g.is_root())
        && reason == Some(LimitReason::ModelCalls)
        && member.calls_blocked(tx).await?
    {
        return Ok(Resume::InvalidDelta);
    }
    let root = if blocked.any() {
        Some(id.0)
    } else {
        waiting.as_ref().and_then(|w| w.root)
    };
    if !valid_deltas(body)
        || (waiting.is_none() && !blocked.addressed_by(body))
        || (reason == Some(LimitReason::ModelCalls) && body.extra_model_calls.is_none())
        || (reason == Some(LimitReason::Usd) && body.extra_usd.is_none() && root.is_some())
        || (body.extra_usd.is_some() && (child || root.is_none()))
    {
        return Ok(Resume::InvalidDelta);
    }
    let reopen = blocked.addressed_by(body);
    // A child's maxModelCalls is local. It cannot amend shared counters.
    if !grant(tx, scope, Some(id), root.filter(|_| !child), body).await? {
        return Ok(Resume::InvalidDelta);
    }
    if reopen {
        match guard
            .as_ref()
            .ok_or(StoreError::LedgerInvariant)?
            .resume_pool(tx)
            .await?
        {
            PoolState::Stopped => return Ok(Resume::Conflict),
            PoolState::WaitingOnUsd => return Ok(Resume::WaitingOnUsd { replayed: false }),
            PoolState::Ready => {}
        }
    }
    if let Some(wait) = waiting
        && !wake(tx, app, id, guard, &wait, authority == Authority::Operator).await?
    {
        return Ok(Resume::Conflict);
    }
    if reopen {
        blocked.wake(tx, app, id.0, body).await?;
    }
    Ok(Resume::Accepted)
}

#[derive(Default)]
struct PoolWait {
    usd: bool,
    calls: bool,
}

impl PoolWait {
    async fn load(
        tx: &mut Transaction<'_, Postgres>,
        guard: Option<&Guard>,
    ) -> Result<Self, StoreError> {
        let Some(root) = guard.filter(|g| g.is_root()) else {
            return Ok(Self::default());
        };
        Ok(Self {
            usd: root.spend_limit() == Some(crate::ledger::Dimension::Usd),
            calls: root.calls_blocked(tx).await?,
        })
    }

    fn any(&self) -> bool {
        self.usd || self.calls
    }

    fn addressed_by(&self, body: ResumeRunRequest) -> bool {
        if self.usd {
            body.extra_usd.is_some()
        } else {
            self.calls && body.extra_model_calls.is_some()
        }
    }

    async fn wake(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        app: ApplicationId,
        root: Uuid,
        body: ResumeRunRequest,
    ) -> Result<(), StoreError> {
        let runs: Vec<Uuid> = query_scalar(
            "SELECT r.id FROM execution_node n JOIN run r
             ON (r.application_id,r.execution_root_id,r.id)=(n.application_id,n.root_id,n.id)
             JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
             LEFT JOIN profile_revision p ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
             WHERE (n.application_id,n.root_id)=($1,$2) AND n.wait_kind='limit'
               AND r.status='waiting_mcp_task'
               AND (($3 AND r.limit_wait->>'reason' IN ('usd','credit')) OR
                    ($4 AND r.limit_wait->>'reason'='model_calls'
                        AND (p.max_model_calls IS NULL OR coalesce(r.model_calls,0)<p.max_model_calls::bigint+r.extra_model_calls)))
             ORDER BY r.id",
        )
        .bind(app.0)
        .bind(root)
        .bind(self.usd && body.extra_usd.is_some())
        .bind(self.calls && body.extra_model_calls.is_some())
        .fetch_all(&mut **tx)
        .await?;
        for run in runs {
            let id = RunId(run);
            let guard = Guard::lock(tx, app, id)
                .await?
                .ok_or(StoreError::LedgerInvariant)?;
            if let Some(wait) = locked(tx, app, id).await?
                && !wait.expired
                && matches!(wait.info.reason, LimitReason::Usd | LimitReason::ModelCalls)
            {
                // A stopped or expired branch is no longer eligible.
                wake(tx, app, id, Some(guard), &wait, false).await?;
            }
        }
        Ok(())
    }
}

async fn grant(
    tx: &mut Transaction<'_, Postgres>,
    scope: ActorScope<'_>,
    id: Option<RunId>,
    root: Option<Uuid>,
    body: ResumeRunRequest,
) -> Result<bool, StoreError> {
    let app = scope.application_id.0;
    let calls = i64::from(body.extra_model_calls.unwrap_or(0));
    if let Some(usd) = body.extra_usd {
        let changed = query(
            "UPDATE execution_root SET max_usd=max_usd+$3::text::numeric
            WHERE (application_id,id)=($1,$2) AND ledger_format=2 AND state='open'
              AND max_usd+$3::text::numeric <= '1.7976931348623157e308'::numeric",
        )
        .bind(app)
        .bind(root)
        .bind(usd.to_string())
        .execute(&mut **tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Ok(false);
        }
    }
    if let Some(root) = root
        && calls > 0
    {
        let overflow: bool = query_scalar(
            "SELECT EXISTS(SELECT FROM execution_allocation
            WHERE (application_id,root_id,node_id)=($1,$2,$2)
            AND dimension IN ('model_attempts','model_turns') AND ceiling>2147483647-$3::bigint)",
        )
        .bind(app)
        .bind(root)
        .bind(calls)
        .fetch_one(&mut **tx)
        .await?;
        if overflow {
            return Ok(false);
        }
        query(
            "UPDATE execution_allocation SET ceiling=ceiling+$3,granted=granted+$3,free=free+$3,
               resume_grant=resume_grant+$3,revision=revision+1
               WHERE (application_id,root_id,node_id)=($1,$2,$2)
               AND dimension IN ('model_attempts','model_turns')",
        )
        .bind(app)
        .bind(root)
        .bind(calls)
        .execute(&mut **tx)
        .await?;
    }
    if calls > 0
        && let Some(id) = id
    {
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
    operator: bool,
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
    let probe = operator
        && matches!(
            wait.info.reason,
            LimitReason::RateLimit | LimitReason::SubscriptionWindow | LimitReason::ProviderCredit
        );
    // Ledger claims derive a fresh absolute deadline from the root's remaining
    // budget. A deadline here would expire in the queue and block that claim.
    query(
        "UPDATE run SET
        execution_deadline_at=CASE WHEN execution_node_id IS NULL
            THEN clock_timestamp()+nullif(paused_budget,interval '0') END,
        paused_budget=NULL,
        wait_generation=NULL,limit_wait=NULL,limit_wait_at=NULL,limit_retry_at=NULL,
        retry_provider=$3
        WHERE (application_id,id)=($1,$2)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(probe)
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
          AND (spend_wait_changed(r.application_id,r.execution_root_id,r.limit_wait->>'reason')
            OR r.limit_retry_at<=statement_timestamp() OR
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
            crate::session_history::finish_wait(&mut tx, app, id).await?;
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

/// Resolve the operator's application-scoped root to its immutable owner.
pub async fn execution_owner(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
) -> Result<Option<(String, String)>, StoreError> {
    Ok(query_as("SELECT tenant_id,actor_id FROM execution_root WHERE (application_id,id)=($1,$2) AND ledger_format=2")
        .bind(app.0).bind(id).fetch_optional(pool).await?)
}

pub async fn resume_execution(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: Uuid,
    key: &str,
    body: ResumeRunRequest,
    authority: Authority,
) -> Result<Resume, StoreError> {
    let kind:Option<String>=query_scalar("SELECT kind FROM execution_root WHERE (application_id,id,tenant_id,actor_id)=($1,$2,$3,$4) AND ledger_format=2")
        .bind(scope.application_id.0).bind(id).bind(scope.tenant_id).bind(scope.actor_id).fetch_optional(pool).await?;
    match kind.as_deref() {
        Some("workflow") => {
            resume_workflow_root(pool, scope, patina_contracts::WorkflowId(id), key, body).await
        }
        Some("run" | "team_job") => {
            resume_with_authority(pool, scope, RunId(id), key, body, authority).await
        }
        _ => Ok(Resume::NotFound),
    }
}
