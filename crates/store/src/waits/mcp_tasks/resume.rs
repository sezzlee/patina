use serde_json::json;
use sqlx::{FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::StoreError;
use crate::run::fence::{RunFence, lock_run_fence};
use crate::run::run_steps::{AppendStep, StepKind, append_locked};
use crate::waits::checkpoint::{OUTCOME, WorkflowResume, aad, checkpoint_aad, key};

/// The saved turn and what its task produced, for the run that resumed.
pub struct Resume {
    pub workflow: Option<WorkflowResume>,
    pub box_call: bool,
    pub tool_call_id: Uuid,
    pub server_id: Uuid,
    /// The write the call carries, `sent` again under the resumed fence and in flight, so it
    /// is settled the way any external write is.
    pub operation_id: Option<Uuid>,
    pub checkpoint: Zeroizing<String>,
    pub outcome: Zeroizing<String>,
}

#[derive(FromRow, serde::Deserialize, serde::Serialize)]
struct ResumeRow {
    #[serde(default)]
    #[sqlx(default)]
    workflow: Option<sqlx::types::Json<WorkflowResume>>,
    #[sqlx(default)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    box_binding: Option<(Uuid, i32)>,
    tool_call_id: Uuid,
    server_id: Uuid,
    operation_id: Option<Uuid>,
    sealed_state: String,
    sealed_outcome: String,
    #[serde(default)]
    durable: bool,
}

/// Moves a ready task into the ledger, where it remains available to a recovered claim.
///
/// # Errors
/// Returns an error when the database fails, the grant key is missing, or either part does not
/// open for this run.
#[expect(
    clippy::too_many_lines,
    reason = "Keep the fenced checkpoint transaction and its rollback paths together"
)]
pub async fn take_resume(pool: &PgPool, run: RunFence) -> Result<Option<Resume>, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(None);
    };
    if !guard.permits(&mut tx, run).await? {
        return Ok(None);
    }
    lock_run_fence(&mut tx, run).await?;
    let row: Option<ResumeRow> = query_as(
        "WITH taken AS (
             DELETE FROM run_mcp_task t USING run r
              WHERE (t.application_id, t.run_id) = ($1, $2) AND t.phase = 'ready'
                AND (r.application_id, r.id, r.fence) = (t.application_id, t.run_id, $3)
                AND r.status = 'running' AND r.lease_expires_at > clock_timestamp()
              RETURNING t.application_id, t.run_id, t.tool_call_id, t.server_id, t.operation_id,
                        t.sealed_outcome, r.durable_fence IS NOT NULL AS durable
         ), saved AS (
             DELETE FROM run_agent_checkpoint c USING taken
              WHERE (c.application_id, c.run_id) = (taken.application_id, taken.run_id)
              RETURNING c.sealed_state
         )
         SELECT taken.tool_call_id, taken.server_id, taken.operation_id,
                COALESCE((SELECT sealed_state FROM saved), (SELECT s.payload->>'state' FROM run_step s
                          WHERE (s.application_id, s.run_id) = (taken.application_id, taken.run_id)
                            AND s.kind = 'park' AND s.format = 1
                          ORDER BY s.sequence DESC LIMIT 1)) AS sealed_state,
                taken.sealed_outcome, taken.durable
         FROM taken",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    let pending_box: Option<(Uuid, Uuid, i32)> = query_as(
        "SELECT box_wait_tool_call_id,wait_generation,box_wait_fence FROM run
         WHERE (application_id,id,fence)=($1,$2,$3) AND status='running'
           AND box_attached_fence=fence AND box_wait_tool_call_id IS NOT NULL AND NOT box_resume_consumed
           AND lease_expires_at>clock_timestamp()",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    let mut workflow = None;
    let mut replay_required = false;
    let local = if let Some((call, generation, fence)) = pending_box {
        query(
            "UPDATE run SET box_resume_consumed=true
               WHERE (application_id,id,fence)=($1,$2,$3)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .execute(&mut *tx)
        .await?;
        Some((call, None, String::new(), Some((generation, fence))))
    } else if row.is_none()
        && let Some((call, sealed, kind, required)) =
            crate::coordination::workflows::calls::consume(&mut tx, run).await?
    {
        workflow = Some(sqlx::types::Json(kind));
        replay_required = required;
        let text = key()?.open(
            &sealed,
            aad(run.application_id, run.run_id, OUTCOME).as_bytes(),
        )?;
        Some((
            call,
            None,
            crate::coordination::teams::revalidate(&mut tx, run, call, &text).await?,
            None,
        ))
    } else if row.is_none()
        && let Some((call, operation, result)) =
            crate::waits::run_inputs::continuation::consume(&mut tx, run).await?
    {
        Some((call, operation, serde_json::to_string(&result)?, None))
    } else {
        None
    };
    let row = if let Some((tool_call_id, operation_id, result, box_binding)) = local {
        let (sealed_state, durable): (String, bool) = query_as(
            "WITH saved AS (
                 DELETE FROM run_agent_checkpoint
                 WHERE (application_id, run_id) = ($1, $2)
                 RETURNING sealed_state
             )
             SELECT COALESCE((SELECT sealed_state FROM saved), (
                        SELECT payload->>'state' FROM run_step
                        WHERE (application_id, run_id) = ($1, $2)
                          AND kind = 'park' AND format = 1
                        ORDER BY sequence DESC LIMIT 1
                    )), durable_fence IS NOT NULL
             FROM run WHERE (application_id, id) = ($1, $2)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .fetch_one(&mut *tx)
        .await?;
        let sealed_outcome = key()?.seal(
            &result,
            aad(run.application_id, run.run_id, OUTCOME).as_bytes(),
        )?;
        Some(ResumeRow {
            workflow,
            box_binding,
            tool_call_id,
            server_id: Uuid::nil(),
            operation_id,
            sealed_state,
            sealed_outcome,
            durable,
        })
    } else {
        row
    };
    let row = if let Some(row) = row {
        if row.durable {
            match append_locked(&mut tx, run, StepKind::Resume, &json!(row)).await? {
                AppendStep::CancelRequested | AppendStep::FenceLost => return Ok(None),
                // A split collection or nested call cannot be repeated to reconstruct the result.
                AppendStep::PayloadTooLarge if replay_required => {
                    return Err(StoreError::ResumeTooLarge);
                }
                AppendStep::Committed | AppendStep::PayloadTooLarge => {}
            }
        }
        if row.durable
            && row.operation_id.is_some()
            && append_locked(
                &mut tx,
                run,
                StepKind::ToolIntent,
                &json!({
                    "eventId": row.tool_call_id
                }),
            )
            .await?
                != AppendStep::Committed
        {
            return Ok(None);
        }
        row
    } else {
        // Select the latest park/resume boundary before checking the fence.
        // Filtering first can replay a previous wait after consuming a newer one.
        let saved: Option<sqlx::types::Json<ResumeRow>> = query_scalar(
            "SELECT s.payload FROM run r CROSS JOIN LATERAL (
                 SELECT kind,format,fence,payload FROM run_step
                 WHERE (application_id,run_id)=(r.application_id,r.id)
                   AND kind IN ('request_snapshot','park','task_resume')
                 ORDER BY sequence DESC LIMIT 1
             ) s
             WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3) AND r.status = 'running'
               AND r.lease_expires_at > clock_timestamp() AND s.fence < r.fence
               AND s.kind = 'task_resume' AND s.format = 1",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(saved) = saved else {
            return Ok(None);
        };
        return open_resume(&saved.0, run).map(Some);
    };
    if let Some(operation) = row.operation_id {
        query(
            "UPDATE gateway_operation SET state = 'sent', fence = $3
             WHERE (application_id, run_id, id) = ($1, $2, $4) AND state = 'task_pending'",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(operation)
        .execute(&mut *tx)
        .await?;
        query(
            "UPDATE run SET gateway_write_in_flight = $4
             WHERE (application_id, id, fence) = ($1, $2, $3)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(operation)
        .execute(&mut *tx)
        .await?;
    }
    let resume = open_resume(&row, run)?;
    tx.commit().await?;
    Ok(Some(resume))
}

fn open_resume(row: &ResumeRow, run: RunFence) -> Result<Resume, StoreError> {
    let key = key()?;
    let resume = Resume {
        workflow: row.workflow.as_ref().map(|v| v.0),
        box_call: row.box_binding.is_some(),
        checkpoint: key.open(
            &row.sealed_state,
            checkpoint_aad(run, row.tool_call_id, row.box_binding).as_bytes(),
        )?,
        outcome: key.open(
            &row.sealed_outcome,
            aad(run.application_id, run.run_id, OUTCOME).as_bytes(),
        )?,
        tool_call_id: row.tool_call_id,
        server_id: row.server_id,
        operation_id: row.operation_id,
    };
    Ok(resume)
}
