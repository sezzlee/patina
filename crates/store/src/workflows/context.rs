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
    lock_run_fence(&mut tx, run).await?;
    let owner = query_as::<_, (Uuid,String)>("SELECT w.id,i.path FROM run r JOIN workflow w
        ON (w.application_id,w.id)=(r.application_id,r.workflow_id) JOIN workflow_invocation i
        ON (i.application_id,i.workflow_id,i.run_id)=(r.application_id,r.workflow_id,r.id)
        WHERE r.application_id=$1 AND r.id=$2 AND w.rust_owned AND w.status='running' AND i.status='running'
        FOR NO KEY UPDATE OF w").bind(app.0).bind(run.run_id.0).fetch_optional(&mut *tx).await?;
    let Some((first_run, first_workflow)) = query_as::<_, (bool,bool)>("WITH eligible AS (
        SELECT application_id,id,workflow_id FROM run
        WHERE (application_id,id,fence)=($1,$2,$3) AND status='running' AND lease_expires_at>clock_timestamp()
          AND cancel_requested_at IS NULL AND retention IS DISTINCT FROM 'none' AND workflow_id IS NOT DISTINCT FROM $4
    ), fresh AS (
        INSERT INTO run_problem_call (application_id,run_id,model_step,call_digest)
        SELECT application_id,id,coalesce((SELECT max(sequence) FROM run_step
            WHERE application_id=$1 AND run_id=$2 AND kind='model_response'),0),sha256(convert_to($5,'UTF8'))
        FROM eligible ON CONFLICT DO NOTHING RETURNING run_id
    ), report AS (
        SELECT $6::jsonb->>'category' AS category,sha256(convert_to($6::jsonb->>'message','UTF8')) AS digest FROM fresh
    ), run_count AS (
        INSERT INTO run_problem_summary (application_id,run_id,category,message_digest)
        SELECT $1,$2,category,digest FROM report ON CONFLICT (application_id,run_id,category,message_digest)
        DO UPDATE SET occurrences=run_problem_summary.occurrences+1,last_at=clock_timestamp() RETURNING occurrences
    ), workflow_count AS (
        INSERT INTO workflow_problem_summary (application_id,workflow_id,category,message_digest)
        SELECT $1,$4,category,digest FROM report WHERE $4 IS NOT NULL ON CONFLICT (application_id,workflow_id,category,message_digest)
        DO UPDATE SET occurrences=workflow_problem_summary.occurrences+1,last_at=clock_timestamp() RETURNING occurrences
    ) SELECT EXISTS(SELECT FROM run_count WHERE occurrences=1),EXISTS(SELECT FROM workflow_count WHERE occurrences=1)
      FROM eligible")
        .bind(app.0).bind(run.run_id.0).bind(run.fence).bind(owner.as_ref().map(|(id,_)| *id))
        .bind(call_path).bind(json!({"category":category,"message":message})).fetch_optional(&mut *tx).await? else {
        return Ok(ReportProblemOutcome::Unavailable);
    };
    if first_run {
        query(
            "WITH allocated AS (
        UPDATE run SET last_event_seq=last_event_seq+1, updated_at=clock_timestamp()
        WHERE (application_id,id,fence)=($1,$2,$3)
        RETURNING last_event_seq)
        INSERT INTO run_event(application_id,run_id,seq,type,payload)
        SELECT $1,$2,last_event_seq,'problem.reported',$4 FROM allocated",
        )
        .bind(app.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(json!({"category":category,"message":message}))
        .execute(&mut *tx)
        .await?;
    }
    if let Some((id, path)) = owner.filter(|_| first_workflow) {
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
