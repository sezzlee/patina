mod anomalies;
mod coordinated;
mod harvest;

use std::{collections::BTreeMap, time::Duration};

use chrono::{DateTime, SubsecRound, TimeDelta, Utc};
use patina_contracts::{
    ApplicationId, WorkflowId,
    v1::{
        SubmitWorkflowRequest, WorkflowEventBody as Event, WorkflowFailure,
        WorkflowFailureCode as Code, WorkflowStatus as Status,
    },
};
use patina_runtime::workflow::{
    WorkflowEvaluation, WorkflowInvocationOutcome as Outcome, WorkflowInvocationRequest,
    evaluate_with_rounds,
};
use sqlx::{
    Acquire, PgConnection, PgPool, Postgres, Transaction, query, query_as, query_scalar,
    types::Json,
};
use uuid::Uuid;

use super::{
    AcceptWorkflowRunOutcome as Admission, RecordWorkflowInvocationsOutcome as Record,
    WorkflowStoreError as Error, append_events, invocations, runs,
};

struct Tick {
    app: ApplicationId,
    id: WorkflowId,
    root: Option<Uuid>,
    guard: Option<crate::ledger::Guard>,
    now: DateTime<Utc>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Advance,
    Cancel,
    Expire,
}

/// Reads the database clock, the time every workflow deadline is measured against.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn database_now(pool: &PgPool) -> Result<DateTime<Utc>, Error> {
    Ok(sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await?)
}

/// Bring the next sweep forward only for attempts still awaiting harvest.
/// A late notification from an earlier attempt must preserve retry backoff.
pub async fn wake_finished_steps(
    pool: &PgPool,
    application: Option<ApplicationId>,
    runs: &[Uuid],
) -> Result<(), Error> {
    query(
        "UPDATE workflow w SET due_at = date_trunc('milliseconds', statement_timestamp())
         WHERE ($1::uuid IS NULL OR w.application_id = $1)
           AND w.rust_owned AND w.status = 'running' AND w.due_at > statement_timestamp()
           AND (w.application_id, w.id) IN (
             SELECT r.application_id, r.workflow_id FROM run r JOIN workflow_invocation i
               ON (i.application_id, i.workflow_id, i.run_id) = (r.application_id, r.workflow_id, r.id)
             WHERE r.id = ANY($2) AND i.status = 'running'
               AND r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')
           )",
    )
    .bind(application.map(|app| app.0))
    .bind(runs)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn advance_due_workflows(
    pool: &PgPool,
    application: Option<ApplicationId>,
    now: DateTime<Utc>,
    batch: u32,
    interval: Duration,
) -> Result<u64, Error> {
    let next = now
        .checked_add_signed(TimeDelta::from_std(interval).map_err(|_| Error::InvalidState)?)
        .and_then(|time| DateTime::from_timestamp_millis(time.timestamp_millis()))
        .ok_or(Error::InvalidState)?;
    crate::teams::advance(pool, application, batch).await?;
    super::calls::apply_cancellations(pool, application, now.trunc_subsecs(3), batch).await?;
    let mut advanced = 0;
    let mut failure = None;
    let mut cursor = None::<(DateTime<Utc>, Uuid)>;
    let mut remaining = batch;
    let mut skips = 64;
    while remaining > 0 && skips > 0 {
        let candidates = query_as::<_, (Uuid, Uuid, DateTime<Utc>, Option<Uuid>)>(
            "SELECT application_id, id, due_at,CASE WHEN execution_node_id IS NOT NULL THEN execution_root_id END FROM workflow
         WHERE ($1::uuid IS NULL OR application_id = $1) AND rust_owned AND status = 'running'
           AND (execution_policy_version = ANY($6) OR (execution_policy_version='root-ledger-v2' AND EXISTS (
             SELECT FROM execution_root e WHERE (e.application_id,e.id)=(workflow.application_id,workflow.execution_root_id)
              AND e.ledger_format=2)))
           AND due_at <= $2 AND ($4::timestamptz IS NULL OR (due_at,id) > ($4,$5))
         ORDER BY due_at, id LIMIT $3",
        )
        .bind(application.map(|app| app.0))
        .bind(now)
        .bind(i64::from(remaining.clamp(8, 32)))
        .bind(cursor.map(|pair| pair.0))
        .bind(cursor.map(|pair| pair.1))
        .bind(crate::execution::LEGACY_POLICIES)
        .fetch_all(pool)
        .await?;
        if candidates.is_empty() {
            break;
        }
        for (app, id, due, root) in candidates {
            cursor = Some((due, id));
            let tick = Tick {
                app: ApplicationId(app),
                id: WorkflowId(id),
                root,
                guard: None,
                now,
            };
            match tick.advance(pool, next).await {
                Ok(true) => {
                    advanced += 1;
                    remaining -= 1;
                }
                Ok(false) => skips -= 1,
                Err(error) => {
                    remaining -= 1;
                    let _ = reschedule_failed(pool, app, id, now, next).await;
                    failure = Some(error);
                }
            }
            if remaining == 0 || skips == 0 {
                break;
            }
        }
    }
    super::calls::deliver(pool, application, batch).await?;
    crate::ledger::splits::deliver(pool, application, batch).await?;
    crate::execution::split_answers::complete_ready(pool, application, batch).await?;
    failure.map_or(Ok(advanced), Err)
}

fn failed(code: Code, message: &str, path: Option<String>) -> Status {
    Status::Failed {
        failure: WorkflowFailure {
            code,
            message: message.into(),
            path,
        },
    }
}

fn expired() -> Status {
    failed(
        Code::DeadlineExceeded,
        "The workflow exceeded its deadline.",
        None,
    )
}

/// Moves a workflow whose tick failed behind the rest of the batch.
///
/// The failed tick's transaction is rolled back only when its connection
/// returns to the pool, so its row lock can outlive the error briefly; waiting
/// a bounded time for it, instead of skipping the row, keeps the same
/// workflow from heading the next batch again.
async fn reschedule_failed(
    pool: &PgPool,
    app: Uuid,
    id: Uuid,
    now: DateTime<Utc>,
    next: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    query("SET LOCAL lock_timeout = '1s'")
        .execute(&mut *tx)
        .await?;
    query(
        "UPDATE workflow SET due_at = $4 WHERE application_id = $1 AND id = $2
           AND (execution_policy_version = ANY($5) OR (execution_policy_version='root-ledger-v2' AND EXISTS (
             SELECT FROM execution_root e WHERE (e.application_id,e.id)=(workflow.application_id,workflow.execution_root_id)
              AND e.ledger_format=2)))
           AND rust_owned AND status = 'running' AND due_at <= $3",
    )
    .bind(app)
    .bind(id)
    .bind(now)
    .bind(next)
    .bind(crate::execution::LEGACY_POLICIES)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

impl Tick {
    async fn advance(mut self, pool: &PgPool, next: DateTime<Utc>) -> Result<bool, Error> {
        let mut tx = pool.begin().await?;
        if let Some(root) = self.root {
            // Take the same application → root → lineage locks as spawn_batch
            // before touching workflow, invocation or run rows.
            if query("SELECT FROM application WHERE id=$1 FOR NO KEY UPDATE SKIP LOCKED")
                .bind(self.app.0)
                .fetch_optional(&mut *tx)
                .await?
                .is_none()
            {
                return Ok(false);
            }
            self.guard = crate::ledger::Guard::workflow(&mut tx, self.app, root, self.id.0).await?;
            if self.guard.is_none() {
                return Ok(false);
            }
        }
        // Selection uses the batch cutoff. Execution also accounts for time
        // spent driving earlier workflows and acquiring this connection.
        self.now = self.now.max(
            query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut *tx)
                .await?,
        );
        let Some((cancel, deadline, max_attempts, mut pending, legacy)) = query_as::<_, (bool, DateTime<Utc>, i32, Option<Json<WorkflowFailure>>, bool)>(
            "SELECT cancel_requested_at IS NOT NULL OR workflow_cancel_pending(application_id,id), workflow_deadline(deadline_at,paused_budget,$3), max_attempts, pending_failure, snapshot_id IS NULL FROM workflow
             WHERE application_id = $1 AND id = $2 AND rust_owned AND status = 'running'
               AND (execution_policy_version = ANY($4) OR (execution_policy_version='root-ledger-v2' AND execution_root_id=$5 AND execution_node_id=id))
               AND due_at <= $3 FOR UPDATE SKIP LOCKED",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .bind(self.now)
        .bind(crate::execution::LEGACY_POLICIES).bind(self.root)
        .fetch_optional(&mut *tx)
        .await?
        else {
            return Ok(false);
        };
        // An old API can still submit while the worker is being replaced.
        // Drain through the normal cancellation/settlement path without decoding
        // unpinned requests or picking a profile revision for them.
        if legacy && !cancel {
            let failure = WorkflowFailure {
                code: Code::Internal,
                path: None,
                message: "Workflow predates execution snapshots. Resubmit with pinned definitions."
                    .into(),
            };
            query(
                "UPDATE workflow SET cancel_requested_at=now(),pending_failure=$3
                   WHERE application_id=$1 AND id=$2",
            )
            .bind(self.app.0)
            .bind(self.id.0)
            .bind(Json(&failure))
            .execute(&mut *tx)
            .await?;
            pending = Some(Json(failure));
        }
        let mut mode = if legacy || cancel {
            Mode::Cancel
        } else if deadline <= self.now {
            Mode::Expire
        } else {
            Mode::Advance
        };
        if let Some(guard) = &self.guard {
            if mode == Mode::Advance && guard.deadline(&mut tx).await?.is_none() {
                mode = if guard.exhaustion(&mut tx).await?.is_some() {
                    Mode::Expire
                } else {
                    Mode::Cancel
                };
            }
            if mode != Mode::Advance {
                guard.cancel(&mut tx).await?;
            } else if guard.spend_limit().is_some() {
                return self
                    .commit(tx, Status::Running {}, next.min(deadline))
                    .await;
            }
        }
        let harvest = self.harvest(&mut tx, max_attempts, mode).await?;
        if self.root.is_none() {
            self.check_burn(&mut tx).await?;
        }
        let status = match mode {
            Mode::Cancel | Mode::Expire if harvest.active => Status::Running {},
            Mode::Cancel => pending.map_or(Status::Cancelled {}, |Json(failure)| Status::Failed {
                failure,
            }),
            Mode::Expire => expired(),
            Mode::Advance => {
                return self
                    .evaluate(pool, tx, &harvest.finished, next.min(deadline), deadline)
                    .await;
            }
        };
        self.commit(tx, status, next).await
    }

    async fn commit(
        &self,
        mut tx: Transaction<'_, Postgres>,
        status: Status,
        next: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let status = if let Status::Failed { failure } = &status
            && self.has_running(&mut tx).await?
        {
            // Persist the cause before requesting cancellation. Subsequent ticks
            // only drain attempts, even if another sibling fails as it stops.
            // Discard the workflow grant now so a later registration change
            // cannot replace this cause while cancelled siblings settle.
            query(
                "UPDATE workflow SET pending_failure=coalesce(pending_failure,$3),
                    cancel_requested_at=coalesce(cancel_requested_at,now()),
                    gateway_fenced_token=NULL, gateway_token_digest=NULL
                 WHERE application_id=$1 AND id=$2",
            )
            .bind(self.app.0)
            .bind(self.id.0)
            .bind(Json(failure))
            .execute(&mut *tx)
            .await?;
            if let Some(guard) = &self.guard {
                guard.cancel(&mut tx).await?;
            }
            self.cancel_active(&mut tx).await?;
            Status::Running {}
        } else {
            status
        };
        if matches!(status, Status::Running {}) {
            query("UPDATE workflow SET due_at = $3 WHERE application_id = $1 AND id = $2 AND rust_owned")
                .bind(self.app.0).bind(self.id.0).bind(next)
                .execute(&mut *tx).await?;
        } else {
            self.finish(&mut tx, status).await?;
            if let Some(guard) = &self.guard {
                guard.retire(&mut tx).await?;
            }
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn evaluate(
        &self,
        pool: &PgPool,
        mut tx: Transaction<'_, Postgres>,
        finished: &[String],
        next: DateTime<Utc>,
        deadline: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let Json(request) = query_scalar::<_, Json<SubmitWorkflowRequest>>(
            "SELECT request FROM workflow WHERE application_id = $1 AND id = $2 AND rust_owned",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .fetch_one(&mut *tx)
        .await?;
        let rows = query_as::<_, anomalies::Completed>(
            "SELECT path, output, failure_code, elapsed_ms, cost_microusd FROM workflow_invocation
             WHERE application_id = $1 AND workflow_id = $2 AND status IN ('succeeded', 'failed')",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .fetch_all(&mut *tx)
        .await?;
        let mut outcomes = BTreeMap::new();
        let mut anomalies = anomalies::outliers(&rows, finished);
        for row in rows {
            let outcome = match (row.output, row.failure_code.as_deref()) {
                (Some(value), None) => Outcome::Succeeded(value),
                (None, Some("tool_outcome_uncertain")) => Outcome::Uncertain,
                (None, Some("limit_wait_expired")) => Outcome::LimitWaitExpired,
                (None, Some("budget_exhausted")) => Outcome::BudgetExhausted,
                (None, Some("tool_gateway_unavailable")) => Outcome::GatewayUnavailable,
                (None, Some("tool_contract_changed")) => Outcome::ToolContractChanged,
                (None, Some("invalid_tool_output")) => Outcome::InvalidToolOutput,
                (None, Some(_)) => Outcome::Failed,
                _ => return Err(Error::InvalidState),
            };
            outcomes.insert(row.path, outcome);
        }
        let mut unchanged = BTreeMap::new();
        let evaluation = evaluate_with_rounds(
            request.definition.inline().ok_or(Error::InvalidState)?,
            &request.input,
            &outcomes,
            request.limits.max_invocations,
            &mut unchanged,
        );
        for (path, round) in unchanged {
            anomalies.push(Event::AnomalyDetected {
                kind: anomalies::Kind::UnchangedRound,
                path: Some(path),
                detail: i64::try_from(round)?,
            });
        }
        self.record_anomalies(&mut tx, &anomalies).await?;
        match evaluation {
            WorkflowEvaluation::Complete(result) => {
                self.commit(tx, Status::Succeeded { result }, next).await
            }
            WorkflowEvaluation::Failed(failure) => {
                self.commit(tx, Status::Failed { failure }, next).await
            }
            WorkflowEvaluation::NeedsInvocations(requests) => {
                self.start(pool, tx, &requests, next, deadline).await
            }
        }
    }

    async fn start(
        &self,
        pool: &PgPool,
        mut tx: Transaction<'_, Postgres>,
        requests: &[WorkflowInvocationRequest<'_>],
        next: DateTime<Utc>,
        deadline: DateTime<Utc>,
    ) -> Result<bool, Error> {
        // Preserve the harvest if admission is refused, but roll back new
        // pending rows and their events with the refused batch.
        if self.root.is_some() {
            query("SAVEPOINT workflow_admission")
                .execute(&mut *tx)
                .await?;
        }
        match invocations::record(&mut tx, self.app, self.id, requests, self.now).await? {
            Record::Recorded { .. } => {}
            Record::InvocationLimit => {
                return self
                    .commit(
                        tx,
                        failed(
                            Code::InvocationLimit,
                            "Workflow invocation limit exceeded.",
                            None,
                        ),
                        next,
                    )
                    .await;
            }
            Record::DigestConflict { path } => {
                return self
                    .commit(
                        tx,
                        failed(Code::Internal, "Invocation identity changed.", Some(path)),
                        next,
                    )
                    .await;
            }
            Record::NotFound | Record::NotRunning => return Err(Error::InvalidState),
        }
        let (running, ready, retry): (i64, i64, Option<DateTime<Utc>>) = query_as(
            "SELECT count(*) FILTER(WHERE status='running'),
             count(*) FILTER(WHERE status='pending' AND (retry_at IS NULL OR retry_at<=$3)),
             min(retry_at) FILTER(WHERE status='pending' AND retry_at>$3)
             FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .bind(self.now)
        .fetch_one(&mut *tx)
        .await?;
        let wake = retry.map_or(next, |at| {
            // due_at has millisecond precision. Round the wake-up down so it
            // cannot miss the retry instant. Admission still checks exact retry_at.
            let at = at.trunc_subsecs(3);
            if ready == 0 && running == 0 {
                at.min(deadline)
            } else {
                at.min(next)
            }
        });
        let generation: i32 =
            query_scalar("SELECT last_event_seq FROM workflow WHERE application_id=$1 AND id=$2")
                .bind(self.app.0)
                .bind(self.id.0)
                .fetch_one(&mut *tx)
                .await?;
        if let Some(root) = self.root {
            if ready == 0 {
                return self.commit(tx, Status::Running {}, wake).await;
            }
            return Box::pin(self.spawn(tx, root, generation, running, wake)).await;
        }
        self.commit(tx, Status::Running {}, wake).await?;
        if ready == 0 {
            return Ok(true);
        }
        self.admit(pool, generation, requests, wake).await
    }

    async fn has_running(&self, tx: &mut PgConnection) -> Result<bool, Error> {
        Ok(query_scalar("SELECT EXISTS (SELECT FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2 AND status='running')")
            .bind(self.app.0).bind(self.id.0).fetch_one(tx).await?)
    }

    async fn lock_admission(
        &self,
        tx: &mut PgConnection,
        generation: i32,
    ) -> Result<Option<(i32, i64)>, Error> {
        if query("SELECT id FROM application WHERE id=$1 FOR NO KEY UPDATE SKIP LOCKED")
            .bind(self.app.0)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
        {
            return Ok(None);
        }
        // An intervening admission or harvest changes the event sequence.
        // Never pair stale evaluation requests with a newer pending set.
        Ok(query_as(
            "SELECT max_parallel,
                (SELECT count(*) FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2 AND status='running')
             FROM workflow WHERE application_id=$1 AND id=$2 AND rust_owned
               AND execution_policy_version = ANY($4) AND status='running' AND cancel_requested_at IS NULL AND NOT workflow_cancel_pending(application_id,id) AND last_event_seq=$3
             FOR UPDATE SKIP LOCKED")
            .bind(self.app.0).bind(self.id.0).bind(generation)
            .bind(crate::execution::LEGACY_POLICIES)
            .fetch_optional(tx).await?)
    }

    async fn ready_batch(
        &self,
        tx: &mut PgConnection,
        room: i64,
    ) -> Result<Vec<(String, i32, i32, Option<i32>)>, Error> {
        Ok(query_as(
            "SELECT path, ordinal, attempts + 1,
                (SELECT min(prev.ordinal) FROM workflow_invocation prev
                 WHERE (prev.application_id, prev.workflow_id, prev.request_digest)
                     = (i.application_id, i.workflow_id, i.request_digest)
                   AND prev.ordinal < i.ordinal)
             FROM workflow_invocation i
             WHERE application_id=$1 AND workflow_id=$2 AND status='pending'
               AND (retry_at IS NULL OR retry_at <= $3)
             ORDER BY ordinal LIMIT $4",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .bind(self.now)
        .bind(room)
        .fetch_all(tx)
        .await?)
    }

    async fn admit(
        &self,
        pool: &PgPool,
        generation: i32,
        requests: &[WorkflowInvocationRequest<'_>],
        next: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let mut tx = pool.begin().await?;
        let Some((max_parallel, mut running)) = self.lock_admission(&mut tx, generation).await?
        else {
            return Ok(false);
        };
        let room = (i64::from(max_parallel) - running).max(0);
        let batch = self.ready_batch(&mut tx, room).await?;
        for (path, ordinal, attempt, repeated) in batch {
            let request = requests
                .iter()
                .find(|r| r.path == path)
                .ok_or(Error::InvalidState)?;
            if let Some(first) = repeated {
                self.record_anomalies(
                    &mut tx,
                    &[Event::AnomalyDetected {
                        kind: anomalies::Kind::RepeatedRequest,
                        path: Some(path.clone()),
                        detail: i64::from(first),
                    }],
                )
                .await?;
            }
            let admission = runs::accept(
                tx.begin().await?,
                self.app,
                self.id,
                ordinal,
                attempt,
                request,
                self.now,
            )
            .await?;
            let (code, message, wire) = match admission {
                Admission::Accepted(_) | Admission::Replayed(_) => {
                    running += 1;
                    continue;
                }
                Admission::Capacity => break,
                Admission::BudgetExhausted if running > 0 => break,
                Admission::Expired => return self.commit(tx, expired(), next).await,
                Admission::BudgetExhausted => (
                    Code::BudgetExhausted,
                    "The workflow budget cannot cover the next attempt.",
                    "budget_exhausted",
                ),
                Admission::ToolContractChanged => (
                    Code::ToolContractChanged,
                    "The gateway contract changed.",
                    "tool_contract_changed",
                ),
                Admission::GatewayUnavailable => (
                    Code::ToolGatewayUnavailable,
                    "The workflow gateway is unavailable.",
                    "tool_gateway_unavailable",
                ),
                Admission::ProfileUnavailable => (
                    Code::InvocationFailed,
                    "The invocation profile is unavailable.",
                    "refused",
                ),
                Admission::Conflict => {
                    return self
                        .commit(
                            tx,
                            failed(Code::Internal, "Invocation admission conflict.", Some(path)),
                            next,
                        )
                        .await;
                }
                Admission::NotFound | Admission::NotRunning => return Err(Error::InvalidState),
            };
            if !request.routes_failure {
                return self
                    .commit(tx, failed(code, message, Some(path)), next)
                    .await;
            }
            // A refusal happened before a run existed. Persist its outcome so
            // the evaluator can route it without fabricating an attempt or run.
            query("UPDATE workflow_invocation SET status='failed',failure_code=$4,failure_message=$5,retry_at=NULL
                   WHERE application_id=$1 AND workflow_id=$2 AND ordinal=$3")
                .bind(self.app.0).bind(self.id.0).bind(ordinal).bind(wire).bind(message).execute(&mut *tx).await?;
            break;
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn finish(&self, connection: &mut PgConnection, status: Status) -> Result<(), Error> {
        let (finished_at, timed_out): (DateTime<Utc>, bool) = query_as(
            "WITH instant AS MATERIALIZED (SELECT greatest($4,clock_timestamp()) AS at),
             decision AS (SELECT at, CASE WHEN $3::jsonb->>'status'='succeeded'
                    AND workflow_deadline(deadline_at,paused_budget,at)<=at
                    THEN $5::jsonb ELSE $3 END AS body
                FROM workflow,instant WHERE application_id=$1 AND id=$2)
             UPDATE workflow SET status=body->>'status',result=body->'result',failure=body->'failure',
                  finished_at=at, due_at = NULL, pending_failure = NULL, gateway_fenced_token = NULL, gateway_token_digest = NULL,
                  gateway_product_fence = NULL, gateway_grant_generation = NULL, gateway_registration_generation = NULL
               FROM decision WHERE application_id = $1 AND id = $2 AND rust_owned AND status = 'running'
               RETURNING finished_at, body <> $3",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .bind(Json(&status))
        .bind(self.now)
        .bind(Json(expired()))
        .fetch_one(&mut *connection)
        .await?;
        let status = if timed_out { expired() } else { status };
        let event = match status {
            Status::Succeeded { .. } => Event::Succeeded {},
            Status::Failed { failure } => Event::Failed { failure },
            Status::Cancelled {} => Event::Cancelled {},
            Status::Running {} => return Err(Error::InvalidState),
        };
        Ok(append_events(connection, self.app, self.id, &[event], finished_at).await?)
    }
}

// Maintenance can reach a stopped workflow before the next driver tick.
// Harvest the final run outcomes and preserve the first failure whichever
// path gets the lock first. The ledger already holds the root and lineage.
pub(crate) async fn finish_stopped(
    tx: &mut Transaction<'_, Postgres>,
    app: ApplicationId,
    root: Uuid,
    id: WorkflowId,
) -> Result<bool, Error> {
    let Some((now, attempts, pending)) = query_as::<
        _,
        (DateTime<Utc>, i32, Option<Json<WorkflowFailure>>),
    >(
        "UPDATE workflow SET cancel_requested_at=coalesce(cancel_requested_at,clock_timestamp())
         WHERE (application_id,execution_root_id,id)=($1,$2,$3) AND status='running'
         RETURNING clock_timestamp(),max_attempts,pending_failure",
    )
    .bind(app.0)
    .bind(root)
    .bind(id.0)
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(false);
    };
    let tick = Tick {
        app,
        id,
        root: Some(root),
        guard: None,
        now,
    };
    if tick.harvest(tx, attempts, Mode::Cancel).await?.active {
        return Ok(true);
    }
    let status = pending.map_or(Status::Cancelled {}, |Json(failure)| Status::Failed {
        failure,
    });
    tick.finish(tx, status).await?;
    Ok(false)
}
