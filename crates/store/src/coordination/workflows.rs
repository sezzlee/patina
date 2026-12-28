use patina_tools::mcp::user_catalog::CatalogScope;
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
    access::scope::ActorScope,
    gateway::{
        prepare_grant,
        user_catalog::{self, Listed, Registration},
    },
    ledger::workflow::Resolution,
    session::sessions::{AdmissionLock, lock_application_for_admission},
};

pub(crate) mod calls;
pub use calls::{CallRefusal, WorkflowCapacity, targets as workflow_targets};
mod context;
mod driver;
mod invocations;
mod lifecycle;
pub(crate) mod pins;
mod reads;
pub use context::{ReportProblemOutcome, WorkflowTurn, report_problem, workflow_turn};

pub(crate) use driver::finish_stopped;
pub use driver::{advance_due_workflows, database_now, wake_finished_steps};
pub use invocations::{RecordWorkflowInvocationsOutcome, record_workflow_invocations};
pub use lifecycle::{
    DeleteWorkflowOutcome, cancel_workflow, delete_expired_workflows, delete_workflow,
};
pub use reads::{get_workflow, list_workflow_events, list_workflow_invocations};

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

impl From<WorkflowStoreError> for StoreError {
    fn from(error: WorkflowStoreError) -> Self {
        match error {
            WorkflowStoreError::Query(e) => Self::Query(e),
            WorkflowStoreError::Grant(e)
            | WorkflowStoreError::Admission(e)
            | WorkflowStoreError::Cancellation(e) => e,
            WorkflowStoreError::Json(e) => Self::Policy(e),
            _ => Self::InvalidPolicy,
        }
    }
}

pub enum SubmitWorkflowOutcome {
    Catalog(crate::definitions::catalog::Refusal),
    Accepted(Workflow),
    Replayed(Workflow),
    IdempotencyConflict,
    InvalidDeadline,
    PlanLimitExceeded(patina_contracts::v1::PlanLimitExceeded),
    Invalid(InvalidWorkflow),
    GatewayUnavailable,
    CatalogRequired(Box<user_catalog::Pending>),
    CatalogRefused(patina_tools::mcp::user_catalog::Refusal),
    ContractMismatch(String),
    BudgetUnavailable,
    PolicyRefused(crate::access::policy::PolicyRefusal),
    LedgerUnavailable,
    AuthorityExceeded,
    DepthExceeded,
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
    submit_listed(pool, scope, key, request, now, None).await
}

pub async fn submit_listed(
    pool: &PgPool,
    scope: ActorScope<'_>,
    key: &str,
    request: &SubmitWorkflowRequest,
    now: DateTime<Utc>,
    listed: Option<&Listed<'_>>,
) -> Result<SubmitWorkflowOutcome, WorkflowStoreError> {
    if request
        .tool_gateway
        .as_ref()
        .is_some_and(|g| g.catalog_digest().is_none())
    {
        return Ok(SubmitWorkflowOutcome::CatalogRefused(
            patina_tools::mcp::user_catalog::Refusal::MissingDigest,
        ));
    }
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
    let gateway_owns_writes: bool =
        query_scalar("SELECT gateway_owns_writes FROM application WHERE id=$1")
            .bind(app.0)
            .fetch_one(&mut *tx)
            .await?;
    if !gateway_owns_writes
        && request
            .policy
            .as_ref()
            .is_some_and(|p| p.approvals == Some(patina_contracts::v1::Approvals::Gateway))
    {
        return Ok(SubmitWorkflowOutcome::PolicyRefused(
            crate::access::policy::PolicyRefusal::PolicyOutsideEnvelope {
                violations: vec![crate::access::policy::EnvelopeViolation::GatewayOwnedWrites],
            },
        ));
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
    let resolved = match crate::definitions::catalog::resolve_workflow(
        &mut tx,
        app,
        &request.definition,
    )
    .await
    {
        Ok(r) => r,
        Err(crate::definitions::catalog::CatalogError::Refused(
            crate::definitions::catalog::Refusal::AuthorityExceeded,
        )) => {
            return Ok(SubmitWorkflowOutcome::AuthorityExceeded);
        }
        Err(crate::definitions::catalog::CatalogError::Refused(r)) => {
            return Ok(SubmitWorkflowOutcome::Catalog(r));
        }
        Err(crate::definitions::catalog::CatalogError::Store(e)) => return Err(e.into()),
    };
    let nested = resolved.has_step_workflows;
    if nested && !crate::execution::fleet::nested_workflow_fleet_ready(&mut tx).await? {
        return Ok(SubmitWorkflowOutcome::Catalog(
            crate::definitions::catalog::Refusal::WorkersUpdating,
        ));
    }
    let result = admit_resolved(&mut tx, scope, key, request, resolved, now, listed).await?;
    if let SubmitWorkflowOutcome::Accepted(workflow) = &result {
        if nested
            && !matches!(
                crate::ledger::mark_nested_workflow_root(&mut tx, scope, workflow.id.0).await?,
                crate::ledger::Outcome::Applied(())
            )
        {
            return Ok(SubmitWorkflowOutcome::Catalog(
                crate::definitions::catalog::Refusal::WorkersUpdating,
            ));
        }
        tx.commit().await?;
    }
    Ok(result)
}

#[expect(
    clippy::too_many_lines,
    reason = "Admission, resource allocation and the first event commit atomically."
)]
async fn admit_resolved(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    scope: ActorScope<'_>,
    key: &str,
    request: &SubmitWorkflowRequest,
    mut resolved: crate::definitions::catalog::Resolved<patina_contracts::v1::WorkflowDefinition>,
    now: DateTime<Utc>,
    listed: Option<&Listed<'_>>,
) -> Result<SubmitWorkflowOutcome, WorkflowStoreError> {
    let app = scope.application_id;
    let deadline = request
        .deadline_at
        .parse::<DateTime<Utc>>()
        .map_err(|_| WorkflowStoreError::InvalidState)?;
    let digest = workflow_digest(request)?;
    if !output_validator(&resolved.body.input_schema).is_ok_and(|v| v.is_valid(&request.input))
        || !patina_contracts::v1::storable_value(&request.input)
        || (resolved.body.root.uses_gateway() && request.tool_gateway.is_none())
    {
        return Ok(SubmitWorkflowOutcome::Catalog(
            crate::definitions::catalog::Refusal::Invalid,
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
    let (invocations, parallel) = sqlx::query_as::<_, (i32, i32)>(
        "SELECT root_max_invocations,least(root_max_parallel,$2) FROM application
             WHERE id=$1",
    )
    .bind(app.0)
    .bind(i32::try_from(limits.max_parallel)?)
    .fetch_one(&mut **tx)
    .await?;
    limits.max_invocations = limits.max_invocations.min(usize::try_from(invocations)?);
    limits.max_parallel = limits.max_parallel.min(usize::try_from(parallel)?);
    if let Some(p) = request.resource_limits.and_then(|l| l.max_parallel) {
        limits.max_parallel = limits.max_parallel.min(usize::try_from(p)?);
    }
    let bound = match patina_runtime::workflow::invocation_bound(&resolved.body, &limits) {
        Ok(n) => n,
        Err(details) => return Ok(SubmitWorkflowOutcome::PlanLimitExceeded(details)),
    };
    // Only a value-only plan can fit a zero ledger ceiling. The workflow
    // table requires a positive evaluator limit even when no step can run.
    limits.max_invocations = limits.max_invocations.max(1);
    stored["limits"] = serde_json::to_value(&limits)?;
    let mut pending = None;
    let mut offer = None;
    let grant = if let Some(grant) = &request.tool_gateway {
        let Some(prepared) = prepare_grant(tx, app, grant).await? else {
            return Ok(SubmitWorkflowOutcome::GatewayUnavailable);
        };
        let id = request
            .gateway_scope_id
            .ok_or(WorkflowStoreError::InvalidState)?;
        let current = match user_catalog::registration(
            tx,
            scope,
            CatalogScope::Workflow(id),
            &format!("{key}:{}", hex::encode(digest)),
            prepared.registration,
            grant
                .catalog_digest()
                .ok_or(WorkflowStoreError::InvalidState)?,
        )
        .await?
        {
            Registration::Refused(error) => {
                return Ok(SubmitWorkflowOutcome::CatalogRefused(error));
            }
            Registration::Dynamic(p) => p,
        };
        if let Some(listed) = listed {
            match listed
                .matches(&current, grant)
                .and_then(|()| listed.workflow())
            {
                Ok(verified) => offer = Some(verified),
                Err(error) => return Ok(SubmitWorkflowOutcome::CatalogRefused(error)),
            }
        } else {
            pending = Some(current);
        }
        Some(prepared)
    } else if listed.is_some() {
        return Ok(SubmitWorkflowOutcome::AuthorityExceeded);
    } else {
        None
    };
    let agents;
    let root = {
        use crate::ledger::{self, Outcome};
        let binding = match ledger::workflow::resolve(
            tx,
            app.0,
            &mut resolved,
            stored.get("policy"),
            offer.as_ref(),
        )
        .await
        {
            Ok(Resolution::Bound(binding, rights)) => {
                agents = rights;
                binding
            }
            Ok(Resolution::Mismatch(path)) => {
                return Ok(SubmitWorkflowOutcome::ContractMismatch(path));
            }
            Ok(Resolution::Exceeded) => return Ok(SubmitWorkflowOutcome::AuthorityExceeded),
            Err(StoreError::Policy(_) | StoreError::InvalidPolicy) => {
                return Ok(SubmitWorkflowOutcome::LedgerUnavailable);
            }
            Err(e) => return Err(e.into()),
        };
        if let Some(pending) = pending {
            return Ok(SubmitWorkflowOutcome::CatalogRequired(pending));
        }
        match ledger::admit_workflow(
            tx,
            scope,
            key,
            &digest,
            request,
            (&limits, bound),
            (&binding, resolved.requires_planning),
        )
        .await?
        {
            Outcome::Applied(id) => id,
            Outcome::AllocationExceeded(crate::ledger::Dimension::ApplicationBudget) => {
                return Ok(SubmitWorkflowOutcome::BudgetUnavailable);
            }
            Outcome::DepthExceeded => return Ok(SubmitWorkflowOutcome::DepthExceeded),
            _ => return Ok(SubmitWorkflowOutcome::LedgerUnavailable),
        }
    };
    if grant.is_some()
        && !matches!(
            crate::ledger::mark_workflow_user_catalog_root(tx, scope, root).await?,
            crate::ledger::Outcome::Applied(())
        )
    {
        return Ok(SubmitWorkflowOutcome::Catalog(
            crate::definitions::catalog::Refusal::WorkersUpdating,
        ));
    }
    let inserted: Option<Uuid> = query_scalar(
        "INSERT INTO workflow (id,execution_node_id,application_id, tenant_id, actor_id, accepted_key, digest, request,
            max_invocations, max_parallel, max_attempts, deadline_at, due_at, created_at, updated_at, rust_owned,snapshot_id,definition_identity,targets,execution_digest,execution_parent_run_id,experiment_variant_id,execution_policy_version,user_catalog_digest,user_catalog_agent_rights)
         VALUES ($18,$18,$1, $2, $3, $4, $5, $6, $7, $8, $9, least($10,(SELECT wall_deadline_at FROM execution_root WHERE application_id=$1 AND id=$18)), $11, $11, $11, true,$12,$13,$14,sha256('patina/workflow-execution/v1'::bytea || uuid_send($12) || $5::bytea),$15,$16,$17,$19,$20)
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
    .bind(None::<Uuid>).bind(request.experiment_variant_id.as_deref()).bind(crate::execution::fleet::AUTHORITY).bind(root)
    .bind(grant.as_ref().and_then(|g|g.catalog_digest.as_deref())).bind(grant.as_ref().map(|_|agents))
    .fetch_optional(&mut **tx)
    .await?;
    let Some(id) = inserted.map(WorkflowId) else {
        let Some(found) = submission(tx, scope, key).await? else {
            return Ok(SubmitWorkflowOutcome::IdempotencyConflict);
        };
        return replay(tx, scope, found, &digest).await;
    };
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
    if let Some(listed) = listed {
        listed.pin_root(tx, root).await?;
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
