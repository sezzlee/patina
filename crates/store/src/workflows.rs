use std::num::TryFromIntError;

use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, WorkflowId,
    v1::{InvalidWorkflow, SubmitWorkflowRequest, Workflow, WorkflowEventBody, workflow_digest},
};
use patina_runtime::workflow::output_validator;
use sqlx::{FromRow, PgConnection, PgPool, query, query_as, query_scalar, types::Json};
use thiserror::Error;
use uuid::Uuid;

use crate::{
    StoreError,
    gateway::prepare_grant,
    sessions::{ActorScope, AdmissionLock, lock_application_for_admission},
};

pub(crate) mod calls;
pub use calls::{CallRefusal, targets as workflow_targets};
mod context;
mod driver;
mod invocations;
mod lifecycle;
mod reads;
pub(crate) mod runs;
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
    Catalog(crate::catalog::Refusal),
    Accepted(Workflow),
    Replayed(Workflow),
    IdempotencyConflict,
    InvalidDeadline,
    PlanLimitExceeded(patina_contracts::v1::PlanLimitExceeded),
    Invalid(InvalidWorkflow),
    GatewayUnavailable,
    BudgetUnavailable,
    PolicyUnavailable,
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
    if let Err(error) = request.validate() {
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
    if query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT FROM application WHERE id=$1 AND execution_policy_version=ANY($2))",
    )
    .bind(app.0)
    .bind(crate::execution::LEDGER_POLICIES)
    .fetch_one(&mut *tx)
    .await?
    {
        return Ok(SubmitWorkflowOutcome::PolicyUnavailable);
    }
    let Ok(deadline) = request.deadline_at.parse::<DateTime<Utc>>() else {
        return Ok(SubmitWorkflowOutcome::InvalidDeadline);
    };
    if deadline.timestamp_millis() <= now.timestamp_millis() {
        return Ok(SubmitWorkflowOutcome::InvalidDeadline);
    }
    if let Some(body) = request.definition.inline()
        && let Err(e) = patina_runtime::workflow::validate_workflow_definition(body)
    {
        return Ok(SubmitWorkflowOutcome::Invalid(e));
    }
    let resolved = match crate::catalog::resolve_workflow(&mut tx, app, &request.definition).await {
        Ok(r) => r,
        Err(crate::catalog::CatalogError::Refused(r)) => {
            return Ok(SubmitWorkflowOutcome::Catalog(r));
        }
        Err(crate::catalog::CatalogError::Store(e)) => return Err(e.into()),
    };
    let result = admit_resolved(&mut tx, scope, key, request, resolved, now, None).await?;
    if matches!(result, SubmitWorkflowOutcome::Accepted(_)) {
        tx.commit().await?;
    }
    Ok(result)
}

#[expect(
    clippy::too_many_lines,
    reason = "Admission, credit reservation and the first event must commit atomically for either caller."
)]
async fn admit_resolved(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    scope: ActorScope<'_>,
    key: &str,
    request: &SubmitWorkflowRequest,
    resolved: crate::catalog::Resolved<patina_contracts::v1::WorkflowDefinition>,
    now: DateTime<Utc>,
    parent: Option<crate::execution::RunFence>,
) -> Result<SubmitWorkflowOutcome, WorkflowStoreError> {
    let app = scope.application_id;
    let deadline = request
        .deadline_at
        .parse::<DateTime<Utc>>()
        .map_err(|_| WorkflowStoreError::InvalidState)?;
    let digest = workflow_digest(request)?;
    if !output_validator(&resolved.body.input_schema).is_ok_and(|v| v.is_valid(&request.input))
        || !patina_contracts::v1::storable_value(&request.input)
        || (resolved.body.root.uses_gateway() && request.tool_gateway.is_none() && parent.is_none())
    {
        return Ok(SubmitWorkflowOutcome::Catalog(
            crate::catalog::Refusal::Invalid,
        ));
    }
    let mut stored = serde_json::to_value(request)?;
    if let Some(object) = stored.as_object_mut() {
        object.remove("experimentVariantId");
    }
    stored["definition"] = serde_json::json!({"type":"inline","definition":resolved.body});
    let mut limits =
        serde_json::from_value::<patina_contracts::v1::WorkflowLimits>(stored["limits"].take())?;
    if let Some(max) = &resolved.body.limits {
        limits.max_parallel = limits.max_parallel.min(max.max_parallel);
        limits.max_invocations = limits.max_invocations.min(max.max_invocations);
        limits.max_attempts = limits.max_attempts.min(max.max_attempts);
    }
    if let Err(details) = patina_runtime::workflow::invocation_bound(&resolved.body, &limits) {
        return Ok(SubmitWorkflowOutcome::PlanLimitExceeded(details));
    }
    stored["limits"] = serde_json::to_value(&limits)?;
    let grant = if let Some(run) = parent.filter(|_| resolved.body.root.uses_gateway()) {
        let Some(grant) = crate::gateway::parent_grant(tx, run).await? else {
            return Ok(SubmitWorkflowOutcome::GatewayUnavailable);
        };
        Some(grant)
    } else if let Some(grant) = &request.tool_gateway {
        let Some(prepared) = prepare_grant(tx, app, grant).await? else {
            return Ok(SubmitWorkflowOutcome::GatewayUnavailable);
        };
        Some(prepared)
    } else {
        None
    };
    let inserted: Option<Uuid> = query_scalar(
        "INSERT INTO workflow (application_id, tenant_id, actor_id, accepted_key, digest, request,
            max_invocations, max_parallel, max_attempts, deadline_at, due_at, created_at, updated_at, rust_owned,snapshot_id,definition_identity,targets,execution_digest,execution_parent_run_id,experiment_variant_id,execution_policy_version)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11, $11, true,$12,$13,$14,sha256('patina/workflow-execution/v1'::bytea || uuid_send($12) || $5::bytea),$15,$16,$17)
         ON CONFLICT (application_id, tenant_id, actor_id, accepted_key) DO NOTHING RETURNING id",
    )
    .bind(app.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(key)
    .bind(digest.as_slice())
    .bind(stored)
    .bind(i32::try_from(limits.max_invocations)?)
    .bind(i32::try_from(limits.max_parallel)?)
    .bind(i32::try_from(limits.max_attempts)?)
    .bind(deadline)
    .bind(now).bind(resolved.id).bind(Json(&resolved.identity)).bind(resolved.targets)
    .bind(parent.map(|r|r.run_id.0)).bind(request.experiment_variant_id.as_deref()).bind(crate::execution::deployment_policy())
    .fetch_optional(&mut **tx)
    .await?;
    let Some(id) = inserted.map(WorkflowId) else {
        let Some(found) = submission(tx, scope, key).await? else {
            return Ok(SubmitWorkflowOutcome::IdempotencyConflict);
        };
        return replay(tx, scope, found, &digest).await;
    };
    if !crate::credits::reserve_workflow(tx, scope, id, parent.is_some())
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
        .execute(&mut **tx)
        .await?;
    }
    let snapshot_digest =
        query_scalar("SELECT digest FROM execution_snapshot WHERE application_id=$1 AND id=$2")
            .bind(app.0)
            .bind(resolved.id)
            .fetch_one(&mut **tx)
            .await?;
    append_events(
        tx,
        app,
        id,
        &[WorkflowEventBody::Started {
            definition: Some(resolved.identity),
            snapshot_digest: Some(snapshot_digest),
        }],
        now,
    )
    .await?;
    let workflow = reads::load(tx, scope, id)
        .await?
        .ok_or(WorkflowStoreError::InvalidState)?;

    Ok(SubmitWorkflowOutcome::Accepted(workflow))
}

pub(crate) async fn append_events(
    connection: &mut PgConnection,
    app: ApplicationId,
    id: WorkflowId,
    events: &[WorkflowEventBody],
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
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
