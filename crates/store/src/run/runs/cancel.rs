use patina_contracts::{ApplicationId, RunId};
use sqlx::{PgPool, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

use super::RUN_DISPATCH_TOPIC;
use super::reads::{RunWithProfile, run_with_profile_sql};
use crate::{StoreError, access::scope::ActorScope};

pub async fn request_run_cancel(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run_id: RunId,
) -> Result<Option<RunWithProfile>, StoreError> {
    let mut tx = pool.begin().await?;
    let visible = query_scalar::<_, Uuid>(
        "SELECT r.id FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         WHERE r.application_id = $1::uuid AND s.tenant_id = $2::text AND s.actor_id = $3::text AND r.id = $4::uuid
           AND r.workflow_id IS NULL AND s.split_owner_node_id IS NULL",
    )
    .bind(scope.application_id.0).bind(scope.tenant_id).bind(scope.actor_id).bind(run_id.0)
    .fetch_optional(&mut *tx).await?;
    if visible.is_none() {
        return Ok(None);
    }
    cancel_run_in_transaction(&mut tx, scope.application_id, run_id).await?;
    let row = query_as(run_with_profile_sql!("r.id = $2::uuid"))
        .bind(scope.application_id.0)
        .bind(run_id.0)
        .fetch_optional(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(row)
}

pub async fn cancel_run_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    application_id: ApplicationId,
    run_id: RunId,
) -> Result<(), StoreError> {
    if let Some(guard) = crate::ledger::Guard::lock(tx, application_id, run_id).await? {
        guard.lock_split_runs(tx).await?;
        crate::waits::mcp_tasks::lock_input_workflow(tx, application_id, run_id).await?;
        guard.cancel(tx).await?;
    }
    // A terminal run takes no lock through either cancellation update.
    // Keep it and its session visible through the response read.
    query("SELECT id FROM run WHERE (application_id,id)=($1,$2) FOR KEY SHARE")
        .bind(application_id.0)
        .bind(run_id.0)
        .execute(&mut **tx)
        .await?;
    cancel_operational(tx, application_id, run_id).await
}

#[expect(
    clippy::too_many_lines,
    reason = "Run cancellation and all pending destination events share a single transaction"
)]
pub(crate) async fn cancel_operational(
    tx: &mut Transaction<'_, Postgres>,
    application_id: ApplicationId,
    run_id: RunId,
) -> Result<(), StoreError> {
    query(
        "UPDATE run SET cancel_requested_at = COALESCE(cancel_requested_at, now()), updated_at = now()
         WHERE application_id = $1::uuid AND id = $2::uuid AND status NOT IN ('succeeded', 'failed', 'cancelled')",
    )
    .bind(application_id.0).bind(run_id.0).execute(&mut **tx).await?;
    // The ledger drains children later. Close their questions before publishing
    // the owner's terminal event so subscribers see the resolutions.
    query(
        "UPDATE run_input i SET state='closed',resolution='run_cancelled'
           FROM visible_run_inputs($1,$2,NULL) v
           WHERE (i.application_id,i.run_id,i.id)=($1,v.asking_run,v.input_id)
             AND v.origin IS NOT NULL AND i.state='open'",
    )
    .bind(application_id.0)
    .bind(run_id.0)
    .execute(&mut **tx)
    .await?;
    // Team order: lead run, root turn, job clock. The UPDATE above
    // locks the run before the outcome trigger records cancellation.
    crate::coordination::teams::stop_root(tx, application_id, run_id).await?;
    // A parked run, or one queued to resume, ends here too. Its open tool call is closed, and a
    // write whose task has not finished leaves the run in `needs_attention` instead.
    let ended = query_as::<_, (i32, bool, Option<Uuid>)>(
        "WITH parked AS (
             SELECT box_wait_tool_call_id AS tool_call_id, false AS unresolved FROM run WHERE (application_id,id)=($1,$2)
                AND box_wait_tool_call_id IS NOT NULL
             UNION ALL
             SELECT rejected_call_id, false FROM run_agent_checkpoint
             WHERE (application_id,run_id)=($1,$2) AND rejected_call_id IS NOT NULL
             UNION ALL
             SELECT c.tool_call_id, false FROM workflow_call c JOIN run r
               ON (r.application_id,r.id,r.wait_generation)=(c.application_id,c.parent_run_id,c.wait_generation)
             WHERE (r.application_id,r.id)=($1,$2) AND c.state IN ('waiting','ready','abandoned')
             UNION ALL
             SELECT t.tool_call_id,
                    EXISTS (SELECT FROM gateway_operation o
                            WHERE (o.application_id, o.run_id, o.id)
                                = (t.application_id, t.run_id, t.operation_id)
                              AND o.state = 'task_pending') AS unresolved
             FROM run_mcp_task t WHERE (t.application_id, t.run_id) = ($1::uuid, $2::uuid)
               AND t.phase IN ('working', 'ready')
             UNION ALL
             SELECT DISTINCT i.tool_call_id,
                    EXISTS (SELECT FROM gateway_operation o
                            WHERE (o.application_id,o.run_id,o.tool_call_id) = (i.application_id,i.run_id,i.tool_call_id)
                              AND o.effect='write' AND o.state IN ('sent','task_pending'))
             FROM run_input i JOIN run r ON (r.application_id,r.id,r.wait_generation) = (i.application_id,i.run_id,i.wait_generation)
             WHERE (r.application_id,r.id) = ($1,$2) AND r.sealed_continuation IS NOT NULL
         ), expiry AS (
             SELECT stop_reason FROM execution_root WHERE application_id=$1
               AND id=coalesce((
                   SELECT r.execution_root_id FROM run r JOIN run_agent_checkpoint c
                     ON (c.application_id,c.run_id,c.fence,c.split_answer_generation)=
                        (r.application_id,r.id,r.fence,r.wait_generation)
                   WHERE (r.application_id,r.id)=($1,$2) AND r.status='waiting_mcp_task'
               ),$2)
               AND stop_reason IN ('execution','wall','human_wait')
               AND NOT coalesce((SELECT unresolved FROM parked),false)
         )
         UPDATE run SET
             failure_code=CASE WHEN EXISTS(SELECT FROM expiry) THEN 'resource_exhausted' END,
             failure_message=CASE WHEN EXISTS(SELECT FROM expiry) THEN 'The execution reached its time limit.' END,
             failure_reason=(SELECT stop_reason FROM expiry),
             status = CASE WHEN (SELECT unresolved FROM parked) THEN 'needs_attention'::run_status
                           WHEN EXISTS(SELECT FROM expiry) THEN 'failed'::run_status
                           ELSE 'cancelled'::run_status END,
             attention = CASE WHEN (SELECT unresolved FROM parked) THEN 'recovery_unsupported' END,
             attention_at = CASE WHEN (SELECT unresolved FROM parked) THEN now() END,
             finished_at = CASE WHEN (SELECT unresolved FROM parked) THEN NULL ELSE now() END,
             box_preparation_id = NULL, box_preparation_expires_at = NULL,
             paused_budget = NULL, updated_at = now(),
             last_event_seq = last_event_seq + 1 + (EXISTS (SELECT FROM parked))::int
         WHERE application_id = $1::uuid AND id = $2::uuid
           AND (status IN ('queued', 'waiting_mcp_task')
                OR (status = 'needs_attention' AND NOT EXISTS (SELECT FROM parked)
                    AND NOT EXISTS (
                        SELECT FROM execution_plan p
                        CROSS JOIN LATERAL plan_write_sources(p.application_id,p.root_id,p.id) s
                        WHERE (p.application_id,p.owner_run_id)=($1,$2) AND s.disposition='uncertain')))
         RETURNING last_event_seq, status = 'needs_attention', (SELECT tool_call_id FROM parked)",
    )
    .bind(application_id.0)
    .bind(run_id.0)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((seq, attention, parked_call)) = ended {
        query("DELETE FROM outbox WHERE run_id = $1 AND topic = $2")
            .bind(run_id.0)
            .bind(RUN_DISPATCH_TOPIC)
            .execute(&mut **tx)
            .await?;
        if let Some(tool_call) = parked_call {
            query(
                "INSERT INTO run_event (application_id, run_id, seq, type, payload)
                 VALUES ($1, $2, $3, 'tool.completed', jsonb_build_object('toolCallId', $4::uuid,
                         'outcome', CASE WHEN $5 THEN 'uncertain' ELSE 'failed' END))",
            )
            .bind(application_id.0)
            .bind(run_id.0)
            .bind(seq - 1)
            .bind(tool_call)
            .bind(attention)
            .execute(&mut **tx)
            .await?;
        }
        if attention {
            query(
                "INSERT INTO run_event (application_id, run_id, seq, type, payload)
                 VALUES ($1, $2, $3, 'status.changed', '{\"status\":\"needs_attention\"}'::jsonb)",
            )
            .bind(application_id.0)
            .bind(run_id.0)
            .bind(seq)
            .execute(&mut **tx)
            .await?;
            return Ok(());
        }
        crate::session::session_history::finish_wait(tx, application_id, run_id).await?;
        query("DELETE FROM provider_run_permit WHERE application_id = $1 AND run_id = $2")
            .bind(application_id.0)
            .bind(run_id.0)
            .execute(&mut **tx)
            .await?;
        query(
            "WITH expired AS (SELECT failure_code,failure_message,failure_reason FROM run WHERE (application_id,id)=($1,$2) AND status='failed')
             INSERT INTO run_event (application_id,run_id,seq,type,payload)
             SELECT $1,$2,$3,'run.failed',jsonb_build_object('failure',jsonb_build_object('code',failure_code,'message',failure_message,'reason',failure_reason)) FROM expired
             UNION ALL SELECT $1,$2,$3,'run.cancelled','{}'::jsonb WHERE NOT EXISTS(SELECT FROM expired)",
        )
        .bind(application_id.0)
        .bind(run_id.0)
        .bind(seq)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}
