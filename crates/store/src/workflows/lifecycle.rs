use patina_contracts::{ApplicationId, WorkflowId, v1::Workflow};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::{ActorScope, StoreError, WorkflowStoreError, reads};

pub enum DeleteWorkflowOutcome {
    Deleted,
    Running,
    NotFound,
}

pub async fn cancel_workflow(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: WorkflowId,
) -> Result<Option<Workflow>, WorkflowStoreError> {
    let mut tx = pool.begin().await?;
    if let Some(root) = query_scalar(
        "SELECT e.id FROM workflow w JOIN execution_root e ON (e.application_id,e.id)=(w.application_id,w.execution_root_id)
         WHERE (w.application_id,w.id,w.tenant_id,w.actor_id)=($1,$2,$3,$4)
           AND e.ledger_format=2 AND w.rust_owned AND w.status='running'")
        .bind(scope.application_id.0).bind(id.0).bind(scope.tenant_id).bind(scope.actor_id)
        .fetch_optional(&mut *tx).await? {
        crate::ledger::cancel(&mut tx, scope, root, id.0).await.map_err(WorkflowStoreError::Cancellation)?;
    }
    query(
        "UPDATE workflow SET cancel_requested_at = now(), due_at = now(), updated_at = now()
         WHERE application_id = $1 AND id = $2 AND tenant_id = $3 AND actor_id = $4
           AND rust_owned AND status = 'running' AND cancel_requested_at IS NULL",
    )
    .bind(scope.application_id.0)
    .bind(id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .execute(&mut *tx)
    .await?;
    let workflow = reads::load(&mut tx, scope, id).await?;
    tx.commit().await?;
    Ok(workflow)
}

pub async fn delete_workflow(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: WorkflowId,
) -> Result<DeleteWorkflowOutcome, WorkflowStoreError> {
    let mut tx = pool.begin().await?;
    let running: Option<bool> = query_scalar(
        "SELECT w.status = 'running' OR plan_blocks_retention(w.application_id,w.execution_root_id)
           OR EXISTS(SELECT FROM workflow_call WHERE application_id=$1 AND child_workflow_id=$2 AND state IN ('waiting','ready'))
           OR (w.execution_parent_run_id IS NOT NULL AND EXISTS (
             SELECT FROM execution_root e WHERE (e.application_id,e.id)=(w.application_id,w.execution_root_id)
               AND e.requires_nested_workflow AND e.state<>'closed'))
         FROM workflow w WHERE application_id = $1 AND id = $2
         AND tenant_id = $3 AND actor_id = $4 AND rust_owned FOR UPDATE",
    )
    .bind(scope.application_id.0)
    .bind(id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(&mut *tx)
    .await?;
    match running {
        None => return Ok(DeleteWorkflowOutcome::NotFound),
        Some(true) => return Ok(DeleteWorkflowOutcome::Running),
        Some(false) => remove(&mut tx, scope.application_id.0, id.0).await?,
    }
    tx.commit().await?;
    Ok(DeleteWorkflowOutcome::Deleted)
}

async fn remove(connection: &mut PgConnection, app: Uuid, id: Uuid) -> Result<(), sqlx::Error> {
    query(
        "WITH removed AS (
            DELETE FROM workflow WHERE application_id = $1 AND id = $2 AND rust_owned
              AND status <> 'running' RETURNING application_id, id
         ), retired AS (
            UPDATE session s SET workflow_retired = true FROM removed
            WHERE (s.application_id, s.workflow_id) = (removed.application_id, removed.id)
            RETURNING s.application_id, s.id
         ) UPDATE credit_reservation c SET actor_id = NULL, session_id = NULL FROM retired
           WHERE (c.application_id, c.session_id) = (retired.application_id, retired.id)",
    )
    .bind(app)
    .bind(id)
    .execute(connection)
    .await?;
    Ok(())
}

pub async fn delete_expired_workflows(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    let due: Vec<(Uuid, Uuid)> = query_as(
        "SELECT w.application_id, w.id FROM workflow w JOIN application a ON a.id = w.application_id
         WHERE ($1::uuid IS NULL OR w.application_id = $1) AND w.rust_owned AND w.status <> 'running'
           AND NOT plan_blocks_retention(w.application_id,w.execution_root_id)
           AND w.finished_at < now() - a.run_retention_days * interval '24 hours'
           AND NOT EXISTS(SELECT FROM workflow_call c WHERE (c.application_id,c.child_workflow_id)=(w.application_id,w.id) AND c.state IN ('waiting','ready'))
           AND NOT EXISTS(SELECT FROM execution_root e WHERE (e.application_id,e.id)=(w.application_id,w.execution_root_id)
             AND w.execution_parent_run_id IS NOT NULL AND e.requires_nested_workflow AND e.state<>'closed')
         ORDER BY w.finished_at, w.id LIMIT $2 FOR UPDATE OF w SKIP LOCKED",
    )
    .bind(application.map(|app| app.0))
    .bind(i64::from(limit))
    .fetch_all(&mut *tx)
    .await?;
    for &(app, id) in &due {
        remove(&mut tx, app, id).await?;
    }
    tx.commit().await?;
    crate::catalog::collect_unused(pool, application, limit).await?;
    Ok(due.len() as u64)
}
