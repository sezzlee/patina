mod anomalies;
mod harvest;

use std::{collections::BTreeMap, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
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
    let mut advanced = 0;
    let mut failure = None;
    let mut cursor = None::<(DateTime<Utc>, Uuid)>;
    let mut remaining = batch;
    let mut skips = 64;
    while remaining > 0 && skips > 0 {
        let candidates = query_as::<_, (Uuid, Uuid, DateTime<Utc>)>(
            "SELECT application_id, id, due_at FROM workflow
         WHERE ($1::uuid IS NULL OR application_id = $1) AND rust_owned AND status = 'running'
           AND due_at <= $2 AND ($4::timestamptz IS NULL OR (due_at,id) > ($4,$5))
         ORDER BY due_at, id LIMIT $3",
        )
        .bind(application.map(|app| app.0))
        .bind(now)
        .bind(i64::from(remaining.clamp(8, 32)))
        .bind(cursor.map(|pair| pair.0))
        .bind(cursor.map(|pair| pair.1))
        .fetch_all(pool)
        .await?;
        if candidates.is_empty() {
            break;
        }
        for (app, id, due) in candidates {
            cursor = Some((due, id));
            let tick = Tick {
                app: ApplicationId(app),
                id: WorkflowId(id),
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
           AND rust_owned AND status = 'running' AND due_at <= $3",
    )
    .bind(app)
    .bind(id)
    .bind(now)
    .bind(next)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

impl Tick {
    async fn advance(&self, pool: &PgPool, next: DateTime<Utc>) -> Result<bool, Error> {
        let mut tx = pool.begin().await?;
        let Some((cancel, deadline, max_attempts, pending)) = query_as::<_, (bool, DateTime<Utc>, i32, Option<Json<WorkflowFailure>>)>(
            "SELECT cancel_requested_at IS NOT NULL, deadline_at, max_attempts, pending_failure FROM workflow
             WHERE application_id = $1 AND id = $2 AND rust_owned AND status = 'running'
               AND due_at <= $3 FOR UPDATE SKIP LOCKED",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .bind(self.now)
        .fetch_optional(&mut *tx)
        .await?
        else {
            return Ok(false);
        };
        let mode = if cancel {
            Mode::Cancel
        } else if deadline <= self.now {
            Mode::Expire
        } else {
            Mode::Advance
        };
        let harvest = self.harvest(&mut tx, max_attempts, mode).await?;
        self.check_burn(&mut tx).await?;
        let status = match mode {
            _ if harvest.active => Status::Running {},
            Mode::Cancel => pending.map_or(Status::Cancelled {}, |Json(failure)| Status::Failed {
                failure,
            }),
            Mode::Expire => expired(),
            Mode::Advance if harvest.exhausted.is_some() => failed(
                Code::BudgetExhausted,
                "The workflow budget cannot cover the next model request.",
                harvest.exhausted,
            ),
            Mode::Advance => {
                return self
                    .evaluate(pool, tx, &harvest.finished, next.min(deadline))
                    .await;
            }
        };
        self.commit(
            tx,
            status,
            if mode == Mode::Advance {
                next.min(deadline)
            } else {
                next
            },
        )
        .await
    }

    async fn commit(
        &self,
        mut tx: Transaction<'_, Postgres>,
        status: Status,
        next: DateTime<Utc>,
    ) -> Result<bool, Error> {
        if matches!(status, Status::Running {}) {
            query("UPDATE workflow SET due_at = $3 WHERE application_id = $1 AND id = $2 AND rust_owned")
                .bind(self.app.0).bind(self.id.0).bind(next)
                .execute(&mut *tx).await?;
        } else {
            self.finish(&mut tx, status).await?;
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
                (None, Some(_)) => Outcome::Failed,
                _ => return Err(Error::InvalidState),
            };
            outcomes.insert(row.path, outcome);
        }
        let mut unchanged = BTreeMap::new();
        let evaluation = evaluate_with_rounds(
            &request.definition,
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
                self.start(pool, tx, &requests, next).await
            }
        }
    }

    async fn start(
        &self,
        pool: &PgPool,
        mut tx: Transaction<'_, Postgres>,
        requests: &[WorkflowInvocationRequest<'_>],
        next: DateTime<Utc>,
    ) -> Result<bool, Error> {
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
        let request = requests.first().ok_or(Error::InvalidState)?;
        let (ordinal, attempt, repeated) = query_as::<_, (i32, i32, Option<i32>)>(
            "SELECT ordinal, attempts + 1, (SELECT min(prev.ordinal) FROM workflow_invocation prev
                WHERE (prev.application_id,prev.workflow_id,prev.request_digest)=(i.application_id,i.workflow_id,i.request_digest)
                  AND prev.ordinal < i.ordinal) FROM workflow_invocation i
             WHERE application_id = $1 AND workflow_id = $2 AND path = $3 AND status = 'pending'",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .bind(&request.path)
        .fetch_one(&mut *tx)
        .await?;
        if let Some(first) = repeated {
            self.record_anomalies(
                &mut tx,
                &[Event::AnomalyDetected {
                    kind: anomalies::Kind::RepeatedRequest,
                    path: Some(request.path.clone()),
                    detail: i64::from(first),
                }],
            )
            .await?;
        }
        self.commit(tx, Status::Running {}, next).await?;
        self.admit(pool, ordinal, attempt, request).await
    }

    async fn admit(
        &self,
        pool: &PgPool,
        ordinal: i32,
        attempt: i32,
        request: &WorkflowInvocationRequest<'_>,
    ) -> Result<bool, Error> {
        let mut tx = pool.begin().await?;
        if query("SELECT id FROM application WHERE id = $1 FOR NO KEY UPDATE SKIP LOCKED")
            .bind(self.app.0)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
        {
            return Ok(false);
        }
        if query(
            "SELECT id FROM workflow WHERE application_id=$1 AND id=$2 AND rust_owned
                  AND status='running' AND cancel_requested_at IS NULL FOR UPDATE SKIP LOCKED",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .fetch_optional(&mut *tx)
        .await?
        .is_none()
        {
            return Ok(false);
        }
        if !query_scalar::<_,bool>("SELECT EXISTS (SELECT FROM workflow_invocation
                  WHERE application_id=$1 AND workflow_id=$2 AND ordinal=$3 AND status='pending' AND attempts+1=$4)
                  AND NOT EXISTS (SELECT FROM workflow_invocation
                  WHERE application_id=$1 AND workflow_id=$2 AND status='running')")
            .bind(self.app.0).bind(self.id.0).bind(ordinal).bind(attempt).fetch_one(&mut *tx).await? {
            return Ok(false);
        }
        let savepoint = tx.begin().await?;
        let admission = runs::accept(
            savepoint, self.app, self.id, ordinal, attempt, request, self.now,
        )
        .await?;
        let status = match admission {
            Admission::Accepted(_) | Admission::Replayed(_) | Admission::Capacity => {
                Status::Running {}
            }
            Admission::Expired => expired(),
            Admission::BudgetExhausted => failed(
                Code::BudgetExhausted,
                "The workflow budget cannot cover the next attempt.",
                Some(request.path.clone()),
            ),
            Admission::GatewayUnavailable => failed(
                Code::ToolGatewayUnavailable,
                "The workflow gateway is unavailable.",
                Some(request.path.clone()),
            ),
            Admission::ProfileUnavailable => failed(
                Code::InvocationFailed,
                "The invocation profile is unavailable.",
                Some(request.path.clone()),
            ),
            Admission::Conflict => failed(
                Code::Internal,
                "Invocation admission conflict.",
                Some(request.path.clone()),
            ),
            Admission::NotFound | Admission::NotRunning => return Err(Error::InvalidState),
        };
        if !matches!(status, Status::Running {}) {
            self.finish(&mut tx, status).await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn finish(&self, connection: &mut PgConnection, status: Status) -> Result<(), Error> {
        query("UPDATE workflow SET status = $3::jsonb->>'status', result = $3::jsonb->'result', failure = $3::jsonb->'failure',
                  finished_at = $4, due_at = NULL, pending_failure = NULL, gateway_fenced_token = NULL, gateway_token_digest = NULL,
                  gateway_product_fence = NULL, gateway_grant_generation = NULL, gateway_registration_generation = NULL
               WHERE application_id = $1 AND id = $2 AND rust_owned AND status = 'running'")
            .bind(self.app.0).bind(self.id.0).bind(Json(&status)).bind(self.now).execute(&mut *connection).await?;
        let event = match status {
            Status::Succeeded { .. } => Event::Succeeded {},
            Status::Failed { failure } => Event::Failed { failure },
            Status::Cancelled {} => Event::Cancelled {},
            Status::Running {} => return Err(Error::InvalidState),
        };
        append_events(connection, self.app, self.id, &[event], self.now).await
    }
}
