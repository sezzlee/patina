use patina_contracts::{ApplicationId, RunId};
use sqlx::{PgConnection, query, query_as};
use uuid::Uuid;

use crate::StoreError;

macro_rules! end_parked_runs_sql {
    ($due:literal, $code:literal, $message:literal $(, $cleanup:literal)?) => {
        concat!(
            "WITH due AS (",
            $due,
            "), ended AS (
                 UPDATE run r SET
                     status = CASE WHEN due.unresolved THEN 'needs_attention'::run_status
                                   ELSE 'failed'::run_status END,
                     failure_code = CASE WHEN NOT due.unresolved THEN '",
            $code,
            "' END,
                     failure_reason = CASE WHEN NOT due.unresolved AND '",
            $code,
            "' = 'deadline_exceeded' THEN 'deadline' END,
                     failure_message = CASE WHEN NOT due.unresolved THEN '",
            $message,
            "' END,
                     attention = CASE WHEN due.unresolved THEN 'recovery_unsupported' END,
                     attention_at = CASE WHEN due.unresolved THEN clock_timestamp() END,
                     finished_at = CASE WHEN NOT due.unresolved THEN clock_timestamp() END,
                     durable_fence = CASE WHEN durable_fence IS NOT NULL THEN fence + 1 END,
                     fence = fence + 1, gateway_fenced_token = NULL,
                     lease_owner = NULL, lease_expires_at = NULL,",
            $($cleanup,)?
            "
                     last_event_seq = last_event_seq + 1 + (due.tool_call_id IS NOT NULL)::int, updated_at = clock_timestamp()
                 FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)
                 RETURNING r.application_id, r.id, r.last_event_seq, r.status, r.failure_code,
                           r.failure_message, r.failure_reason, r.fence - 1 AS previous_fence,
                           due.tool_call_id, due.unresolved
             ), stopped_wait AS (
                 UPDATE run_partial_turn p SET fence=e.previous_fence+1 FROM ended e
                 WHERE (p.application_id,p.run_id,p.fence)=(e.application_id,e.id,e.previous_fence)
             ), attempts AS (
                 UPDATE attempt a SET ended_at = clock_timestamp() FROM ended e
                 WHERE (a.run_id, a.fence) = (e.id, e.previous_fence) AND a.ended_at IS NULL
             ), permits AS (
                 DELETE FROM provider_run_permit p USING ended e
                 WHERE (p.application_id, p.run_id, p.fence) = (e.application_id, e.id, e.previous_fence)
             ), undispatched AS (
                 DELETE FROM outbox o USING ended e WHERE o.run_id = e.id AND o.topic = 'run.dispatch'
             ), closed AS (
                 INSERT INTO run_event (application_id, run_id, seq, type, payload)
                 SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                        jsonb_build_object('toolCallId', tool_call_id,
                            'outcome', CASE WHEN unresolved THEN 'uncertain' ELSE 'failed' END)
                 FROM ended WHERE tool_call_id IS NOT NULL
             )
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, id, last_event_seq,
                    CASE WHEN status = 'failed' THEN 'run.failed' ELSE 'status.changed' END,
                    CASE WHEN status = 'failed'
                         THEN jsonb_build_object('failure', jsonb_strip_nulls(jsonb_build_object(
                                  'code', failure_code, 'message', failure_message, 'reason', failure_reason)))
                         ELSE '{\"status\":\"needs_attention\"}'::jsonb END
             FROM ended RETURNING application_id, run_id"
        )
    };
}

pub(super) use end_parked_runs_sql;

// The ledger has locked the owning runs. A parent can still be running, or
// queued for a continuation, when a different branch loses a write result.
pub(crate) async fn stop_child_owner(
    conn: &mut PgConnection,
    app: Uuid,
    root: Uuid,
    owner: Uuid,
) -> Result<bool, StoreError> {
    let ended = query(end_parked_runs_sql!(
        "SELECT r.application_id,r.id,true AS unresolved,
                coalesce(parked_tool_call(r.application_id,r.id)::text,
                    (SELECT CASE WHEN type='tool.requested' THEN payload->>'toolCallId' END
                     FROM run_event WHERE (application_id,run_id)=($1,$3)
                       AND type IN ('tool.requested','tool.completed') ORDER BY seq DESC LIMIT 1)) AS tool_call_id
           FROM run r WHERE (r.application_id,r.execution_root_id,r.id)=($1,$2,$3)
             AND r.status IN ('running','queued','waiting_mcp_task')",
        "internal",
        "The child run needs attention.",
        "wait_generation=NULL, gateway_write_in_flight=NULL, box_mutation_in_flight=NULL,
         box_preparation_id=NULL, box_preparation_expires_at=NULL,"
    )).bind(app).bind(root).bind(owner).execute(conn).await?;
    Ok(ended.rows_affected() == 1)
}

/// Ends every run parked on, or woken from, a task of `server_id` in the caller's transaction,
/// before deleting the server.
pub(crate) async fn end_for_server(
    tx: &mut PgConnection,
    app: ApplicationId,
    server_id: Uuid,
) -> Result<u64, StoreError> {
    // A worker can claim a woken run before taking its checkpoint. Lock its run first,
    // then re-read the task to see whether that worker already took it.
    query(
        "SELECT r.id FROM run r
         WHERE r.application_id = $1
           AND r.status IN ('waiting_mcp_task', 'queued', 'running')
           AND (EXISTS (SELECT FROM run_mcp_task t
                        WHERE (t.application_id, t.run_id, t.server_id) = ($1, r.id, $2)
                          AND t.phase IN ('working', 'ready'))
                OR (r.sealed_continuation IS NOT NULL AND EXISTS (
                    SELECT FROM run_input i WHERE (i.application_id, i.run_id, i.server_id, i.wait_generation)
                        = ($1, r.id, $2, r.wait_generation))))
         ORDER BY r.id FOR NO KEY UPDATE OF r",
    )
    .bind(app.0)
    .bind(server_id)
    .execute(&mut *tx)
    .await?;
    let written = query_as::<_, (Uuid,Uuid)>(end_parked_runs_sql!(
        "SELECT r.application_id, r.id, parked_tool_call(r.application_id, r.id) AS tool_call_id,
                EXISTS (SELECT FROM gateway_operation o
                        WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                          AND o.state = 'task_pending') AS unresolved
         FROM run r WHERE r.application_id = $1
           AND r.status IN ('waiting_mcp_task', 'queued', 'running')
           AND (EXISTS (SELECT FROM run_mcp_task t
                        WHERE (t.application_id, t.run_id, t.server_id) = ($1, r.id, $2)
                          AND t.phase IN ('working', 'ready') FOR NO KEY UPDATE OF t)
                OR (r.sealed_continuation IS NOT NULL AND EXISTS (
                    SELECT FROM run_input i WHERE (i.application_id, i.run_id, i.server_id, i.wait_generation)
                        = ($1, r.id, $2, r.wait_generation))))
         ORDER BY r.id",
        "tool_gateway_unavailable",
        "The MCP server for the parked call was deleted."
    ))
    .bind(app.0)
    .bind(server_id)
    .fetch_all(&mut *tx)
    .await?;
    finish_waits(tx, written).await
}

async fn finish_waits(conn: &mut PgConnection, rows: Vec<(Uuid, Uuid)>) -> Result<u64, StoreError> {
    let count = rows.len() as u64;
    for (app, id) in rows {
        crate::session::session_history::finish_wait(conn, ApplicationId(app), RunId(id)).await?;
    }
    Ok(count)
}
