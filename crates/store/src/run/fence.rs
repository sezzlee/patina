use patina_contracts::{ApplicationId, RunId};
use sqlx::{PgConnection, query, query_scalar};
use uuid::Uuid;

use crate::StoreError;

#[derive(Clone, Copy)]
pub struct RunFence {
    pub application_id: ApplicationId,
    pub run_id: RunId,
    pub fence: i32,
}

// Hold the live grant against concurrent DELETE until the claim or model
// authorization commits. No matching run means the caller lost its fence.
pub(crate) async fn profile_granted(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Option<bool>, StoreError> {
    Ok(query_scalar(
        "SELECT EXISTS(
            SELECT FROM application_profile p
            WHERE (p.application_id,p.profile_id)=(s.application_id,s.profile_id)
            FOR KEY SHARE)
         FROM run r JOIN session s ON (r.application_id,r.session_id)=(s.application_id,s.id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(tx)
    .await?)
}

// Serialize final dispatch with SDK cancellation (workflow row) and parent
// cancellation (call row), before locking the step run. Never lock the parent.
pub(crate) async fn workflow_dispatch_allowed(
    conn: &mut PgConnection,
    run: RunFence,
) -> Result<bool, StoreError> {
    let workflow = sqlx::query_scalar::<_,Uuid>(
        "SELECT workflow_id FROM run WHERE (application_id,id,fence)=($1,$2,$3) AND workflow_id IS NOT NULL",
    ).bind(run.application_id.0).bind(run.run_id.0).bind(run.fence)
        .fetch_optional(&mut *conn).await?;
    let Some(id) = workflow else {
        return Ok(true);
    };
    let live = sqlx::query_scalar::<_, bool>(
        "SELECT status='running' AND cancel_requested_at IS NULL FROM workflow
         WHERE (application_id,id)=($1,$2) FOR SHARE",
    )
    .bind(run.application_id.0)
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    if live != Some(true) {
        return Ok(false);
    }
    Ok(sqlx::query_scalar(
        "SELECT coalesce((SELECT state='waiting' FROM workflow_call
             WHERE (application_id,child_workflow_id)=($1,$2) FOR SHARE), true)
             AND NOT workflow_cancel_pending($1,$2)",
    )
    .bind(run.application_id.0)
    .bind(id)
    .fetch_one(conn)
    .await?)
}

// A locking statement can evaluate its WHERE clause before waiting on an unchanged row.
pub(crate) async fn lock_run_fence(
    conn: &mut PgConnection,
    run: RunFence,
) -> Result<(), StoreError> {
    query("SELECT id FROM run WHERE (application_id, id, fence) = ($1, $2, $3) FOR NO KEY UPDATE")
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .execute(conn)
        .await?;
    Ok(())
}
