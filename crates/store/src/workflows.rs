use std::num::TryFromIntError;

use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, WorkflowId,
    v1::{InvalidWorkflow, SubmitWorkflowRequest, Workflow, WorkflowEventBody, workflow_digest},
};
use patina_runtime::workflow::validate_workflow_definition;
use sqlx::{FromRow, PgConnection, PgPool, query, query_as, query_scalar, types::Json};
use thiserror::Error;
use uuid::Uuid;

use crate::{
    StoreError,
    gateway::prepare_grant,
    sessions::{ActorScope, AdmissionLock, lock_application_for_admission},
};

mod context;
mod driver;
mod invocations;
mod lifecycle;
mod reads;
mod runs;
pub use context::{ReportProblemOutcome, WorkflowTurn, report_problem, workflow_turn};

pub use driver::{advance_due_workflows, database_now};
pub use invocations::{RecordWorkflowInvocationsOutcome, record_workflow_invocations};
pub use lifecycle::{
    DeleteWorkflowOutcome, cancel_workflow, delete_expired_workflows, delete_workflow,
};
pub use reads::{get_workflow, list_workflow_events, list_workflow_invocations};
pub use runs::{AcceptWorkflowRunOutcome, accept_workflow_run};

#[derive(Debug, Error)]
pub enum WorkflowStoreError {
    #[error("workflow query failed")]
    Query(#[from] sqlx::Error),
    #[error("workflow serialization failed")]
    Json(#[from] serde_json::Error),
    #[error("workflow grant unavailable")]
    Grant(#[from] StoreError),
    #[error("workflow run admission failed")]
    Admission(#[source] StoreError),
    #[error("workflow run cancellation failed")]
    Cancellation(#[source] StoreError),
    #[error("workflow number out of range")]
    Range(#[from] TryFromIntError),
    #[error("invalid workflow page")]
    Page(#[from] InvalidWorkflow),
    #[error("inconsistent workflow state")]
    InvalidState,
}

pub enum SubmitWorkflowOutcome {
    Accepted(Workflow),
    Replayed(Workflow),
    IdempotencyConflict,
    InvalidDeadline,
    Invalid(InvalidWorkflow),
    GatewayUnavailable,
    BudgetUnavailable,
}

#[derive(FromRow)]
struct Submission {
    #[sqlx(try_from = "Uuid")]
    id: WorkflowId,
    digest: Vec<u8>,
}

async fn submission(
    connection: &mut PgConnection,
    scope: ActorScope<'_>,
    key: &str,
) -> Result<Option<Submission>, sqlx::Error> {
    query_as(
        "SELECT id, digest FROM workflow WHERE rust_owned AND application_id = $1
         AND tenant_id = $2 AND actor_id = $3 AND accepted_key = $4",
    )
    .bind(scope.application_id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(key)
    .fetch_optional(connection)
    .await
}

pub async fn find_workflow_by_idempotency_key(
    pool: &PgPool,
    scope: ActorScope<'_>,
    key: &str,
) -> Result<Option<Workflow>, WorkflowStoreError> {
    let mut connection = pool.acquire().await?;
    let Some(found) = submission(&mut connection, scope, key).await? else {
        return Ok(None);
    };
    reads::load(&mut connection, scope, found.id).await
}

async fn replay(
    connection: &mut PgConnection,
    scope: ActorScope<'_>,
    found: Submission,
    digest: &[u8; 32],
) -> Result<SubmitWorkflowOutcome, WorkflowStoreError> {
    if found.digest != digest {
        return Ok(SubmitWorkflowOutcome::IdempotencyConflict);
    }
    let workflow = reads::load(connection, scope, found.id)
        .await?
        .ok_or(WorkflowStoreError::InvalidState)?;
    Ok(SubmitWorkflowOutcome::Replayed(workflow))
}

pub async fn submit_workflow(
    pool: &PgPool,
    scope: ActorScope<'_>,
    key: &str,
    request: &SubmitWorkflowRequest,
    now: DateTime<Utc>,
) -> Result<SubmitWorkflowOutcome, WorkflowStoreError> {
    if let Err(error) = request
        .validate()
        .and_then(|()| validate_workflow_definition(&request.definition))
    {
        return Ok(SubmitWorkflowOutcome::Invalid(error));
    }
    let digest = workflow_digest(request)?;
    let app = scope.application_id;
    let mut tx = pool.begin().await?;
    lock_application_for_admission(&mut tx, app, AdmissionLock::Exclusive)
        .await
        .map_err(WorkflowStoreError::Admission)?;
    if let Some(found) = submission(&mut tx, scope, key).await? {
        return replay(&mut tx, scope, found, &digest).await;
    }
    let Ok(deadline) = request.deadline_at.parse::<DateTime<Utc>>() else {
        return Ok(SubmitWorkflowOutcome::InvalidDeadline);
    };
    if deadline.timestamp_millis() <= now.timestamp_millis() {
        return Ok(SubmitWorkflowOutcome::InvalidDeadline);
    }
    let grant = if let Some(grant) = &request.tool_gateway {
        let Some(prepared) = prepare_grant(&mut tx, app, grant).await? else {
            return Ok(SubmitWorkflowOutcome::GatewayUnavailable);
        };
        Some(prepared)
    } else {
        None
    };
    let inserted: Option<Uuid> = query_scalar(
        "INSERT INTO workflow (application_id, tenant_id, actor_id, accepted_key, digest, request,
            max_invocations, max_parallel, max_attempts, deadline_at, due_at, created_at, updated_at, rust_owned)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11, $11, true)
         ON CONFLICT (application_id, tenant_id, actor_id, accepted_key) DO NOTHING RETURNING id",
    )
    .bind(app.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(key)
    .bind(digest.as_slice())
    .bind(Json(request))
    .bind(i32::try_from(request.limits.max_invocations)?)
    .bind(i32::try_from(request.limits.max_parallel)?)
    .bind(i32::try_from(request.limits.max_attempts)?)
    .bind(deadline)
    .bind(now)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(id) = inserted.map(WorkflowId) else {
        let Some(found) = submission(&mut tx, scope, key).await? else {
            return Ok(SubmitWorkflowOutcome::IdempotencyConflict);
        };
        return replay(&mut tx, scope, found, &digest).await;
    };
    if !crate::credits::reserve_workflow(&mut tx, scope, id)
        .await
        .map_err(WorkflowStoreError::Admission)?
    {
        return Ok(SubmitWorkflowOutcome::BudgetUnavailable);
    }
    if let Some(grant) = grant {
        let (envelope, token_digest) = grant.seal_workflow(app, id)?;
        query(
            "UPDATE workflow SET gateway_fenced_token = $3, gateway_token_digest = $4,
                gateway_product_fence = $5, gateway_grant_generation = $6, gateway_registration_generation = $7
             WHERE application_id = $1 AND id = $2 AND rust_owned",
        )
        .bind(app.0)
        .bind(id.0)
        .bind(envelope)
        .bind(token_digest.as_slice())
        .bind(grant.product_fence)
        .bind(grant.generation)
        .bind(grant.registration)
        .execute(&mut *tx)
        .await?;
    }
    append_events(&mut tx, app, id, &[WorkflowEventBody::Started {}], now).await?;
    let workflow = reads::load(&mut tx, scope, id)
        .await?
        .ok_or(WorkflowStoreError::InvalidState)?;
    tx.commit().await?;
    Ok(SubmitWorkflowOutcome::Accepted(workflow))
}

async fn append_events(
    connection: &mut PgConnection,
    app: ApplicationId,
    id: WorkflowId,
    events: &[WorkflowEventBody],
    now: DateTime<Utc>,
) -> Result<(), WorkflowStoreError> {
    query(
        "WITH advanced AS (
            UPDATE workflow SET last_event_seq = last_event_seq + jsonb_array_length($3),
                updated_at = greatest(updated_at, $4)
            WHERE application_id = $1 AND id = $2 AND rust_owned
            RETURNING last_event_seq - jsonb_array_length($3) AS previous
         )
         INSERT INTO workflow_event (application_id, workflow_id, seq, type, payload, created_at)
         SELECT $1, $2, previous + position::int, body->>'type', body - 'type', $4
         FROM advanced, jsonb_array_elements($3) WITH ORDINALITY AS event(body, position)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(Json(events))
    .bind(now)
    .execute(connection)
    .await?;
    Ok(())
}
