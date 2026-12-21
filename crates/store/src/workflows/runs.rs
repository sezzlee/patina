use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, SessionId, WorkflowId,
    v1::{PositiveInt, WorkflowEventBody},
};
use patina_runtime::workflow::{InvocationTarget, WorkflowInvocationRequest};
use serde_json::{Value, json};
use sqlx::{FromRow, PgPool, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

use super::{WorkflowStoreError, append_events};
use crate::{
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
    ToolContractChanged,
}

#[derive(FromRow)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent state and permission checks from the locked invocation row."
)]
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
    contract_current: bool,
    request_digest: Vec<u8>,
    snapshot_id: Uuid,
    existing_session: Option<Uuid>,
    requires_credit_root: bool,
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

#[expect(
    clippy::too_many_lines,
    reason = "Both target kinds share one fenced invocation admission transaction."
)]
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
        "SELECT i.application_id, i.workflow_id, w.tenant_id, w.actor_id, w.request->'policy' AS policy, workflow_deadline(w.deadline_at,w.paused_budget,greatest($7,statement_timestamp())) AS deadline_at,
                w.status = 'running' AND w.cancel_requested_at IS NULL AND NOT workflow_cancel_pending(w.application_id,w.id) AS running,
                i.status = 'pending' AND i.attempts + 1 = $4 AND $4 <= least(w.max_attempts, (i.request#>>'{retry,maxAttempts}')::int)
                AND (i.attempts=0 OR NOT workflow_step_has_write(i.application_id,w.execution_root_id,i.workflow_id,i.ordinal,i.attempts))
                AND (i.retry_at IS NULL OR i.retry_at <= $7) AS next_attempt,
                        (i.target_identity->>'kind' IS DISTINCT FROM 'tool' OR EXISTS(
                            SELECT FROM mcp_tool_policy t JOIN mcp_server_policy s USING(application_id)
                            JOIN application a ON a.id=s.application_id AND a.gateway_registration_generation=s.registration_generation
                            WHERE t.application_id=i.application_id AND s.enabled AND t.enabled AND t.present
                              AND s.registration_generation=(i.target_identity->>'generation')::bigint
                              AND t.original_name=i.target_identity->>'name'
                              AND t.definition->'inputSchema'=i.request#>'{target,contract,inputSchema}'
                              AND coalesce(t.effect_override,CASE WHEN t.definition->'readOnly'='true' THEN 'read' ELSE 'write' END)=i.target_identity->>'effect'
                        )) AS contract_current,
                        i.request_digest,i.snapshot_id, r.session_id AS existing_session,
                w.requires_credit_root
         FROM workflow w JOIN workflow_invocation i ON (i.application_id, i.workflow_id) = (w.application_id, w.id)
         LEFT JOIN run r ON (r.application_id, r.workflow_id) = (w.application_id, w.id)
                         AND r.idempotency_key = $5
         WHERE w.application_id = $1 AND w.id = $2 AND w.rust_owned AND w.execution_node_id IS NULL
           AND i.ordinal = $3 AND i.path = $6 FOR UPDATE OF w, i",
    )
    .bind(app.0)
    .bind(workflow.0)
    .bind(ordinal)
    .bind(attempt)
    .bind(&key)
    .bind(&request.path)
    .bind(now)
    .fetch_optional(&mut *tx)
    .await? else {
        return Ok(Outcome::NotFound);
    };
    if invocation.request_digest
        != super::invocations::pinned_digest(invocation.snapshot_id, request)?
    {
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
        if !invocation.contract_current {
            return Ok(Outcome::ToolContractChanged);
        }
        if capacity_full(&mut tx, app, &invocation.tenant_id, workflow).await? {
            return Ok(Outcome::Capacity);
        }
        let scope = ActorScope {
            application_id: app,
            tenant_id: &invocation.tenant_id,
            actor_id: &invocation.actor_id,
        };
        let session = match request.target {
            InvocationTarget::Agent { definition } => {
                let CreateSessionOutcome::Created(session) = create_session_in_transaction(
                    &mut tx,
                    scope,
                    &definition.profile.id,
                    i32::try_from(definition.profile.revision.get())?,
                    invocation.policy.as_ref(),
                    Some(workflow),
                )
                .await
                .map_err(WorkflowStoreError::Admission)?
                else {
                    return Ok(Outcome::ProfileUnavailable);
                };
                session.id
            }
            InvocationTarget::Tool { .. } => {
                let id: Uuid = query_scalar(
                    "INSERT INTO session(application_id,tenant_id,actor_id,workflow_id,gateway_target,execution_policy)
                     VALUES($1,$2,$3,$4,$5,$6) RETURNING id",
                )
                .bind(app.0)
                .bind(scope.tenant_id)
                .bind(scope.actor_id)
                .bind(workflow.0)
                .bind(serde_json::to_value(&request.target)?)
                .bind(&invocation.policy)
                .fetch_one(&mut *tx)
                .await?;
                SessionId(id)
            }
        };
        query(
            "UPDATE session s SET snapshot_id=i.snapshot_id,agent_identity=i.target_identity->'agent',agent_body=i.request#>'{target,definition}'
             FROM workflow_invocation i WHERE s.application_id=$1 AND s.id=$2 AND i.application_id=s.application_id AND i.workflow_id=$3 AND i.ordinal=$4",
        )
        .bind(app.0)
        .bind(session.0)
        .bind(workflow.0)
        .bind(ordinal)
        .execute(&mut *tx)
        .await?;
        session
    };
    let outcome = admit(&mut tx, &invocation, session_id, &key, request, remaining).await?;
    if let Outcome::Accepted(run) | Outcome::Replayed(run) = &outcome
        && invocation.running
        && invocation.next_attempt
    {
        query(
            "WITH step AS (
                 UPDATE run SET workflow_step_ordinal=$3, workflow_step_attempt=$4
                 WHERE (application_id,workflow_id,id)=($1,$2,$5)
             )
             UPDATE workflow_invocation SET status = 'running',retry_at=NULL, attempts = $4, run_id = $5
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

pub(crate) async fn capacity_full(
    connection: &mut sqlx::PgConnection,
    app: ApplicationId,
    tenant: &str,
    workflow: WorkflowId,
) -> Result<bool, sqlx::Error> {
    query_scalar(
        "SELECT active.total >= a.max_active_workflow_runs
             OR (SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=$3
                 AND status IN ('queued','running','waiting_mcp_task'))
                >= (SELECT max_parallel FROM workflow WHERE application_id=$1 AND id=$3)
             OR (a.max_active_runs_per_tenant IS NOT NULL AND active.tenant >= a.max_active_runs_per_tenant)
         FROM application a CROSS JOIN LATERAL (
             SELECT count(*) AS total, count(*) FILTER (WHERE w.tenant_id = $2) AS tenant
             FROM run r JOIN workflow w ON (w.application_id, w.id) = (r.application_id, r.workflow_id)
             WHERE r.application_id = a.id AND w.rust_owned
               AND r.status IN ('queued', 'running')
         ) active WHERE a.id = $1",
    )
    .bind(app.0)
    .bind(tenant)
    .bind(workflow.0)
    .fetch_one(connection)
    .await
}

fn narrow(default: i32, requested: Option<PositiveInt>) -> i32 {
    requested
        .and_then(|value| i32::try_from(value.get()).ok())
        .map_or(default, |value| default.min(value))
}

#[expect(
    clippy::too_many_lines,
    reason = "Both target kinds share one fenced invocation admission transaction."
)]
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
    let limits = request.limits.unwrap_or_default();
    let (deadline, max_output_tokens, instructions, model, effort, tools, input) = match request
        .target
    {
        InvocationTarget::Agent { definition } => {
            let revision = session_revision(tx, app, session_id).await?;
            let deadline = narrow(revision.deadline_ms.unwrap_or(i32::MAX), limits.deadline_ms);
            let max_output_tokens = narrow(revision.max_output_tokens, limits.max_output_tokens);
            if (request.output_schema.is_some() && !revision.supports_structured_output())
                || !revision.supports_output_limit(limits.max_output_tokens)
                || !allows_reasoning_effort(
                    &revision.settings,
                    effective_model(&revision.settings, definition.model.as_deref()),
                    definition
                        .reasoning_effort
                        .map(patina_contracts::v1::ReasoningEffort::as_str),
                )
            {
                return Ok(Outcome::ProfileUnavailable);
            }
            (
                deadline,
                max_output_tokens,
                definition.effective_instructions()?,
                definition.model.as_deref(),
                definition.reasoning_effort,
                definition.narrow_tools(None),
                json!({"kind":"text","text":request.input}),
            )
        }
        InvocationTarget::Tool { .. } => (
            narrow(i32::MAX, limits.deadline_ms),
            1,
            None,
            None,
            None,
            None,
            json!({"kind":"gateway","target":request.target,"arguments":serde_json::from_str::<Value>(&request.input)?}),
        ),
    };
    let output_schema = request.output_schema.cloned().map(Value::Object);
    let admission = RunAdmission {
        application_id: app,
        session_id,
        idempotency_key: key,
        request_digest: &invocation.request_digest,
        include_receipt: false,
        input: &input,
        instructions: instructions.as_ref(),
        output_schema: output_schema.as_ref(),
        deadline_ms: Some(i32::try_from(remaining.clamp(1, i64::from(deadline)))?),
        max_output_tokens,
        model,
        weight: 1,
        unsupported_limit: None,
        options: RunOptions {
            reasoning_effort: effort,
            tools: tools.as_ref(),
            max_total_input_wait_ms: limits.max_total_input_wait_ms,
            input_wait_ms: limits
                .input_wait_ms
                .map(|value| i32::try_from(value.get()).unwrap_or(i32::MAX)),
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
                requires_credit_root: invocation.requires_credit_root,
            }),
        )
        .await
        .map_err(WorkflowStoreError::Admission)?
        {
            AcceptRunOutcome::Accepted(accepted) => Outcome::Accepted(accepted.run),
            AcceptRunOutcome::Replayed(accepted) => Outcome::Replayed(accepted.run),
            AcceptRunOutcome::AllowanceExhausted { .. } if invocation.requires_credit_root => {
                Outcome::BudgetExhausted
            }
            AcceptRunOutcome::CapacityExceeded(_)
            | AcceptRunOutcome::QuotaExceeded { .. }
            | AcceptRunOutcome::ApplicationBudgetExhausted { .. }
            | AcceptRunOutcome::LedgerAllowanceExhausted { .. }
            | AcceptRunOutcome::AllowanceExhausted { .. } => Outcome::Capacity,
            AcceptRunOutcome::IdempotencyConflict | AcceptRunOutcome::SessionBusy(_) => {
                Outcome::Conflict
            }
            AcceptRunOutcome::NotFound => Outcome::NotFound,
            AcceptRunOutcome::GatewayUnavailable => Outcome::GatewayUnavailable,
            AcceptRunOutcome::UnsupportedLimit(_)
            | AcceptRunOutcome::McpServerRefused(_)
            | AcceptRunOutcome::SkillRefused(_)
            | AcceptRunOutcome::PolicyRefused(_)
            | AcceptRunOutcome::AuthorityExceeded
            | AcceptRunOutcome::UnsupportedFeature(_) => Outcome::ProfileUnavailable,
        },
    )
}
