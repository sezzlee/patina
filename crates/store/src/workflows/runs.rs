use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, SessionId, WorkflowId,
    v1::{PositiveInt, RunNativeTools, RunToolOverrides, WorkflowEventBody},
};
use patina_runtime::workflow::WorkflowInvocationRequest;
use serde_json::{Value, json};
use sqlx::{FromRow, PgPool, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

use super::{WorkflowStoreError, append_events};
use crate::{
    execution::MIN_OUTPUT_TOKENS,
    profiles::{allows_reasoning_effort, effective_model},
    runs::{
        AcceptRunOutcome, AcceptedRun, RequestedTools, RunAdmission, RunOptions, WorkflowAdmission,
        check_and_accept_run,
    },
    sessions::{
        ActorScope, AdmissionLock, CreateSessionOutcome, create_session_in_transaction,
        lock_application_for_admission, session_revision,
    },
};

#[derive(Debug)]
pub enum AcceptWorkflowRunOutcome {
    Accepted(AcceptedRun),
    Replayed(AcceptedRun),
    NotFound,
    NotRunning,
    Expired,
    Conflict,
    Capacity,
    BudgetExhausted,
    ProfileUnavailable,
    GatewayUnavailable,
}

#[derive(FromRow)]
struct Invocation {
    #[sqlx(try_from = "Uuid")]
    application_id: ApplicationId,
    #[sqlx(try_from = "Uuid")]
    workflow_id: WorkflowId,
    tenant_id: String,
    actor_id: String,
    policy: Option<Value>,
    running: bool,
    deadline_at: DateTime<Utc>,
    next_attempt: bool,
    request_digest: Vec<u8>,
    existing_session: Option<Uuid>,
    budgeted: bool,
}

pub async fn accept_workflow_run(
    pool: &PgPool,
    app: ApplicationId,
    workflow: WorkflowId,
    ordinal: i32,
    attempt: i32,
    request: &WorkflowInvocationRequest<'_>,
    now: DateTime<Utc>,
) -> Result<AcceptWorkflowRunOutcome, WorkflowStoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    lock_application_for_admission(&mut tx, app, AdmissionLock::Exclusive)
        .await
        .map_err(WorkflowStoreError::Admission)?;
    accept(tx, app, workflow, ordinal, attempt, request, now).await
}

pub(super) async fn accept(
    mut tx: Transaction<'_, Postgres>,
    app: ApplicationId,
    workflow: WorkflowId,
    ordinal: i32,
    attempt: i32,
    request: &WorkflowInvocationRequest<'_>,
    now: DateTime<Utc>,
) -> Result<AcceptWorkflowRunOutcome, WorkflowStoreError> {
    use AcceptWorkflowRunOutcome as Outcome;

    let key = format!("workflow:{}:{ordinal}:{attempt}", workflow.0);
    let Some(invocation) = query_as::<_, Invocation>(
        "SELECT i.application_id, i.workflow_id, w.tenant_id, w.actor_id, w.request->'policy' AS policy, w.deadline_at,
                w.status = 'running' AND w.cancel_requested_at IS NULL AS running,
                i.status = 'pending' AND i.attempts + 1 = $4 AND $4 <= w.max_attempts AS next_attempt,
                i.request_digest, r.session_id AS existing_session,
                EXISTS (SELECT FROM workflow_credit_reservation b WHERE (b.application_id, b.workflow_id) = (w.application_id, w.id)) AS budgeted
         FROM workflow w JOIN workflow_invocation i ON (i.application_id, i.workflow_id) = (w.application_id, w.id)
         LEFT JOIN run r ON (r.application_id, r.workflow_id) = (w.application_id, w.id)
                         AND r.idempotency_key = $5 AND r.work_id IS NULL
         WHERE w.application_id = $1 AND w.id = $2 AND w.rust_owned
           AND i.ordinal = $3 AND i.route_id IS NULL AND i.path = $6 FOR UPDATE OF w, i",
    )
    .bind(app.0)
    .bind(workflow.0)
    .bind(ordinal)
    .bind(attempt)
    .bind(&key)
    .bind(&request.path)
    .fetch_optional(&mut *tx)
    .await? else {
        return Ok(Outcome::NotFound);
    };
    if invocation.request_digest != request.digest()? {
        return Ok(Outcome::Conflict);
    }
    let now = now.max(
        sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await?,
    );
    let remaining = (invocation.deadline_at - now).num_milliseconds();
    let session_id = if let Some(existing) = invocation.existing_session {
        SessionId(existing)
    } else {
        if !invocation.running {
            return Ok(Outcome::NotRunning);
        }
        if remaining <= 0 {
            return Ok(Outcome::Expired);
        }
        if !invocation.next_attempt {
            return Ok(Outcome::Conflict);
        }
        if capacity_full(&mut tx, app, &invocation.tenant_id).await? {
            return Ok(Outcome::Capacity);
        }
        let scope = ActorScope {
            application_id: app,
            tenant_id: &invocation.tenant_id,
            actor_id: &invocation.actor_id,
        };
        let revision = request
            .profile_revision
            .map(|value| i32::try_from(value.get()))
            .transpose()?;
        let CreateSessionOutcome::Created(session) = create_session_in_transaction(
            &mut tx,
            scope,
            request.profile_id,
            revision,
            invocation.policy.as_ref(),
            Some(workflow),
        )
        .await
        .map_err(WorkflowStoreError::Admission)?
        else {
            return Ok(Outcome::ProfileUnavailable);
        };
        session.id
    };
    let outcome = admit(&mut tx, &invocation, session_id, &key, request, remaining).await?;
    if let Outcome::Accepted(run) | Outcome::Replayed(run) = &outcome
        && invocation.running
        && invocation.next_attempt
    {
        query(
            "UPDATE workflow_invocation SET status = 'running', attempts = $4, run_id = $5
               WHERE application_id = $1 AND workflow_id = $2 AND ordinal = $3",
        )
        .bind(app.0)
        .bind(workflow.0)
        .bind(ordinal)
        .bind(attempt)
        .bind(run.id.0)
        .execute(&mut *tx)
        .await?;
        let started = WorkflowEventBody::InvocationStarted {
            path: request.path.clone(),
            attempt: serde_json::from_value(json!(attempt))?,
            run_id: run.id,
        };
        append_events(&mut tx, app, workflow, &[started], now).await?;
        tx.commit().await?;
    }
    Ok(outcome)
}

async fn capacity_full(
    connection: &mut sqlx::PgConnection,
    app: ApplicationId,
    tenant: &str,
) -> Result<bool, sqlx::Error> {
    query_scalar(
        "SELECT active.total >= a.max_active_workflow_runs
             OR (a.max_active_runs_per_tenant IS NOT NULL AND active.tenant >= a.max_active_runs_per_tenant)
         FROM application a CROSS JOIN LATERAL (
             SELECT count(*) AS total, count(*) FILTER (WHERE w.tenant_id = $2) AS tenant
             FROM run r JOIN workflow w ON (w.application_id, w.id) = (r.application_id, r.workflow_id)
             WHERE r.application_id = a.id AND w.rust_owned
               AND r.status IN ('queued', 'running', 'waiting_approval', 'recovering')
         ) active WHERE a.id = $1",
    )
    .bind(app.0)
    .bind(tenant)
    .fetch_one(connection)
    .await
}

fn narrow(default: i32, requested: Option<PositiveInt>) -> i32 {
    requested
        .and_then(|value| i32::try_from(value.get()).ok())
        .map_or(default, |value| default.min(value))
}

async fn admit(
    tx: &mut Transaction<'_, Postgres>,
    invocation: &Invocation,
    session_id: SessionId,
    key: &str,
    request: &WorkflowInvocationRequest<'_>,
    remaining: i64,
) -> Result<AcceptWorkflowRunOutcome, WorkflowStoreError> {
    use AcceptWorkflowRunOutcome as Outcome;

    let app = invocation.application_id;
    let workflow = invocation.workflow_id;
    let revision = session_revision(tx, app, session_id).await?;
    let limits = request.limits.unwrap_or_default();
    let deadline = narrow(revision.deadline_ms, limits.deadline_ms);
    let max_output_tokens = narrow(revision.max_output_tokens, limits.max_output_tokens);
    if (request.output_schema.is_some() && revision.capabilities["structuredOutput"] != true)
        || (limits.max_output_tokens.is_some()
            && revision
                .credential_ref
                .as_deref()
                .is_some_and(|value| value.starts_with("chatgpt:")))
        || (max_output_tokens < MIN_OUTPUT_TOKENS && max_output_tokens < revision.max_output_tokens)
        || !allows_reasoning_effort(
            &revision.settings,
            effective_model(&revision.settings, None),
            None,
        )
    {
        return Ok(Outcome::ProfileUnavailable);
    }
    let tools = RunToolOverrides {
        native: Some(RunNativeTools::None),
        web_search: None,
    };
    let instructions = request.instructions.map(serde_json::to_value).transpose()?;
    let output_schema = request.output_schema.cloned().map(Value::Object);
    let admission = RunAdmission {
        application_id: app,
        session_id,
        idempotency_key: key,
        request_digest: &invocation.request_digest,
        limit_aware_digest: None,
        include_receipt: false,
        input: &json!({"kind":"text", "text":request.input}),
        instructions: instructions.as_ref(),
        output_schema: output_schema.as_ref(),
        deadline_ms: i32::try_from(remaining.clamp(1, i64::from(deadline)))?,
        max_output_tokens,
        model: None,
        weight: 1,
        unsupported_limit: None,
        options: RunOptions {
            tools: Some(&tools),
            ..RunOptions::default()
        },
    };
    Ok(
        match check_and_accept_run(
            tx,
            &admission,
            RequestedTools::default(),
            Some(WorkflowAdmission {
                id: workflow,
                gateway: request.gateway,
            }),
        )
        .await
        .map_err(WorkflowStoreError::Admission)?
        {
            AcceptRunOutcome::Accepted(accepted) => Outcome::Accepted(accepted.run),
            AcceptRunOutcome::Replayed(accepted) => Outcome::Replayed(accepted.run),
            AcceptRunOutcome::AllowanceExhausted { .. } if invocation.budgeted => {
                Outcome::BudgetExhausted
            }
            AcceptRunOutcome::CapacityExceeded(_)
            | AcceptRunOutcome::QuotaExceeded { .. }
            | AcceptRunOutcome::AllowanceExhausted { .. } => Outcome::Capacity,
            AcceptRunOutcome::IdempotencyConflict | AcceptRunOutcome::SessionBusy => {
                Outcome::Conflict
            }
            AcceptRunOutcome::NotFound => Outcome::NotFound,
            AcceptRunOutcome::GatewayUnavailable => Outcome::GatewayUnavailable,
            AcceptRunOutcome::UnsupportedLimit(_)
            | AcceptRunOutcome::ModelFixed
            | AcceptRunOutcome::McpServerRefused(_)
            | AcceptRunOutcome::SkillRefused(_)
            | AcceptRunOutcome::PolicyRefused(_)
            | AcceptRunOutcome::UnsupportedFeature(_) => Outcome::ProfileUnavailable,
        },
    )
}
