use chrono::Utc;
use patina_contracts::{
    WorkflowId,
    v1::{ProblemCategory, WorkflowEventBody},
};
use serde_json::json;
use sqlx::{FromRow, PgPool, query, query_as};
use uuid::Uuid;

use super::{WorkflowStoreError, append_events};
use crate::execution::{RunFence, lock_run_fence};

#[derive(FromRow)]
pub struct WorkflowTurn {
    pub attempt: i32,
    pub max_attempts: i32,
    pub remaining: Option<i64>,
}

pub async fn workflow_turn(
    pool: &PgPool,
    run: RunFence,
) -> Result<WorkflowTurn, WorkflowStoreError> {
    Ok(query_as("SELECT i.attempts AS attempt, w.max_attempts,
             b.remaining + refundable_attempt_credit(c) AS remaining
         FROM run r JOIN workflow w ON (w.application_id,w.id) = (r.application_id,r.workflow_id)
         JOIN workflow_invocation i ON (i.application_id,i.workflow_id,i.run_id) = (r.application_id,r.workflow_id,r.id)
         LEFT JOIN workflow_credit_reservation b ON (b.application_id,b.workflow_id) = (w.application_id,w.id)
         LEFT JOIN credit_reservation c ON (c.application_id,c.run_id) = (r.application_id,r.id)
         WHERE (r.application_id,r.id,r.fence) = ($1,$2,$3) AND i.status='running'")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).fetch_one(pool).await?)
}

pub enum ReportProblemOutcome {
    Recorded,
    Unavailable,
}

pub async fn report_problem(
    pool: &PgPool,
    run: RunFence,
    call_path: &str,
    category: ProblemCategory,
    message: String,
) -> Result<ReportProblemOutcome, WorkflowStoreError> {
    let mut tx = pool.begin().await?;
    let app = run.application_id;
    query("SELECT id FROM application WHERE id=$1 FOR SHARE")
        .bind(app.0)
        .execute(&mut *tx)
        .await?;
    // Follow split edges only. Lock the visible owner before its private child,
    // then the workflow. A waiting owner can still receive child reports.
    let Some((visible, workflow)) = query_as::<_, (Uuid, Option<Uuid>)>(
        "SELECT id,workflow_id FROM run
         WHERE application_id=$1 AND id=question_owner($1,$2)
           AND finished_at IS NULL AND cancel_requested_at IS NULL FOR NO KEY UPDATE",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(ReportProblemOutcome::Unavailable);
    };
    if visible != run.run_id.0 {
        lock_run_fence(&mut tx, run).await?;
    }
    let path = if let Some(id) = workflow {
        let Some(path) = sqlx::query_scalar::<_, String>(
            "SELECT i.path FROM workflow w JOIN workflow_invocation i
             ON (i.application_id,i.workflow_id)=(w.application_id,w.id)
             WHERE (w.application_id,w.id,i.run_id)=($1,$2,$3)
               AND w.rust_owned AND w.status='running' AND i.status='running'
             FOR NO KEY UPDATE OF w",
        )
        .bind(app.0)
        .bind(id)
        .bind(visible)
        .fetch_optional(&mut *tx)
        .await?
        else {
            return Ok(ReportProblemOutcome::Unavailable);
        };
        Some((id, path))
    } else {
        None
    };
    let payload = json!({"category":category,"message":message});
    let normalized = message.split_whitespace().collect::<Vec<_>>().join(" ");
    let Some(first_workflow) = sqlx::query_scalar::<_, bool>(include_str!("report_problem.sql"))
        .bind(app.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(workflow)
        .bind(call_path)
        .bind(payload)
        .bind(normalized)
        .bind(visible)
        .fetch_optional(&mut *tx)
        .await?
    else {
        return Ok(ReportProblemOutcome::Unavailable);
    };
    if let Some((id, path)) = path.filter(|_| first_workflow) {
        append_events(
            &mut tx,
            app,
            WorkflowId(id),
            &[WorkflowEventBody::ProblemReported {
                path,
                category,
                message,
            }],
            Utc::now(),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(ReportProblemOutcome::Recorded)
}
