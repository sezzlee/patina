use super::RunFence;
use crate::{StoreError, run::fence::lock_run_fence};
use patina_execution::jobs::JobStatus;
use serde_json::Value;
use sqlx::{PgPool, query, query_as};
use uuid::Uuid;

#[derive(sqlx::FromRow)]
pub struct Job {
    pub number: i32,
    pub tool_call_id: Uuid,
    pub fence: i32,
    pub final_status: Option<Value>,
    pub stop_reason: Option<String>,
    pub announced: bool,
}

pub async fn list(pool: &PgPool, run: RunFence) -> Result<Vec<Job>, StoreError> {
    Ok(query_as(
        "SELECT j.number,j.tool_call_id,j.fence,j.final_status,j.stop_reason,j.announced
        FROM box_job j JOIN run r ON (r.application_id,r.id)=(j.application_id,j.run_id)
        WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running'
        AND r.lease_expires_at>clock_timestamp() ORDER BY j.number",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_all(pool)
    .await?)
}

pub struct JobCall {
    pub id: Uuid,
    pub started: Option<i32>,
}

pub struct End {
    pub status: JobStatus,
    pub streams: Value,
    pub reason: Option<&'static str>,
}

/// The caller has exported the workspace after these exits. Keep an unrelated
/// foreground write armed, even when the last job is now accounted for.
pub async fn finish(pool: &PgPool, run: RunFence, ends: &[End]) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    for end in ends {
        let mut status = serde_json::to_value(end.status.state)?;
        status["elapsed_ms"] = Value::from(end.status.elapsed_ms);
        status["remaining_ms"] = Value::from(0);
        status["stdout"] = end.streams["stdout"].clone();
        status["stderr"] = end.streams["stderr"].clone();
        let changed = query(
            "UPDATE box_job SET final_status=$5,stop_reason=$6
            WHERE (application_id,run_id,fence,tool_call_id)=($1,$2,$3,$4)
            AND final_status IS NULL",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(end.status.id.0)
        .bind(&status)
        .bind(end.reason)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Ok(false);
        }
        query(
            "UPDATE run_result SET referenced=true WHERE (application_id,run_id,fence)=($1,$2,$3)
            AND published AND '@results/' || name IN ($4,$5)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(status["stdout"]["saved_path"].as_str())
        .bind(status["stderr"]["saved_path"].as_str())
        .execute(&mut *tx)
        .await?;
    }
    let saved = query(
        "WITH pending AS (SELECT (SELECT tool_call_id FROM box_job
            WHERE (application_id,run_id)=($1,$2) AND final_status IS NULL LIMIT 1) AS id)
        UPDATE run r SET workspace_during_job=workspace_during_job AND pending.id IS NOT NULL,
          box_mutation_in_flight=CASE WHEN EXISTS (SELECT FROM box_job j
              WHERE (j.application_id,j.run_id,j.tool_call_id)=($1,$2,r.box_mutation_in_flight))
              THEN pending.id ELSE r.box_mutation_in_flight END
        FROM pending WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)
        AND r.status='running' AND r.lease_expires_at>clock_timestamp()",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .execute(&mut *tx)
    .await?;
    if saved.rows_affected() != 1 {
        return Ok(false);
    }
    tx.commit().await?;
    Ok(true)
}
