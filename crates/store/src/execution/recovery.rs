use patina_contracts::{ApplicationId, RunId};
use sqlx::{PgPool, query, query_as};
use uuid::Uuid;

use super::fleet::AUTHORITY;
use crate::{
    StoreError,
    access::profiles::ADAPTER,
    box_capacity::{box_lifetime_ms, needs_box},
    ledger::Guard,
};

pub async fn recover_expired_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<u64, StoreError> {
    crate::ledger::maintain(pool, application).await?;
    let recovered = recover_ledger_runs(pool, application).await?;
    crate::accounting::settlements::publish_pending(pool, application, 100).await?;
    Ok(recovered)
}

pub async fn recover_ledger_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<u64, StoreError> {
    recover_expired_for_adapter(pool, application, ADAPTER).await
}
pub(super) async fn recover_expired_for_adapter(
    pool: &PgPool,
    application: Option<ApplicationId>,
    adapter: &str,
) -> Result<u64, StoreError> {
    let rows: Vec<(Uuid, Uuid)> = query_as(
        "SELECT r.application_id,r.id FROM run r
        JOIN execution_root e ON (e.application_id,e.id)=(r.application_id,r.execution_root_id)
        WHERE ($1::uuid IS NULL OR r.application_id=$1) AND e.ledger_format=2
          AND r.execution_policy_version='root-ledger-v2'
        AND r.status='running' AND r.lease_expires_at<=statement_timestamp()
        ORDER BY r.lease_expires_at,r.id LIMIT 100",
    )
    .bind(application.map(|a| a.0))
    .fetch_all(pool)
    .await?;
    let mut count = 0;
    for (app, id) in rows {
        let app = ApplicationId(app);
        crate::ledger::provider::recover_abandoned(pool, app, RunId(id)).await?;
        let mut tx = pool.begin().await?;
        let Some(guard) = Guard::lock(&mut tx, app, RunId(id)).await? else {
            continue;
        };
        guard.lock_split_runs(&mut tx).await?;
        if recover_batch(&mut *tx, Some(app), adapter, id).await? == 0 {
            continue;
        }
        guard.recovered(&mut tx, RunId(id)).await?;
        tx.commit().await?;
        count += 1;
    }
    Ok(count)
}

async fn recover_batch<'e>(
    executor: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
    application: Option<ApplicationId>,
    adapter: &str,
    ledger: Uuid,
) -> Result<u64, StoreError> {
    let written = query(concat!(
        "WITH due AS (SELECT r.application_id, r.id, coalesce(", pending_tool_call!(), ", parked_tool_call(r.application_id,r.id)::text) AS pending_tool,
             r.gateway_version IS NOT NULL AND r.gateway_fenced_token IS NULL AS rotated,
             r.box_wait_tool_call_id IS NOT NULL AS resuming_box,
             r.cancel_requested_at IS NOT NULL AS cancelled,
             (SELECT e.stop_reason FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id) AND e.stop_reason IN ('wall','execution','human_wait')) AS exhaustion,
             r.durable_fence IS NOT NULL AS protected,
             (r.durable_fence IS NOT NULL AND r.step_sequence > 0) AS durable,
             (r.execution_deadline_at <= clock_timestamp()) IS TRUE AS past_deadline,
             r.graceful_release, r.ledger_unresumable,
             r.recovery_count >= 3 AND NOT r.graceful_release AS exhausted,
             ", unsafe_recovery!(), " AS pending_write,
             EXISTS (SELECT FROM run_step s
                WHERE (s.application_id, s.run_id) = (r.application_id, r.id)
                  AND s.kind = 'local_workspace_change') AS local_workspace_change FROM run r",
        eligible_profile!(plain_agent_run!("")),
        "AND r.status = 'running' AND r.id=$3
           AND r.execution_policy_version='root-ledger-v2'
           AND r.lease_expires_at <= clock_timestamp()
         ORDER BY r.lease_expires_at, r.id LIMIT 100 FOR NO KEY UPDATE OF r SKIP LOCKED
         ), resolved AS (
             SELECT *, CASE
                 WHEN pending_write OR (NOT durable AND NOT cancelled AND NOT rotated) THEN 'needs_attention'
                 WHEN exhaustion IS NOT NULL THEN 'failed' WHEN cancelled THEN 'cancelled'
                 WHEN local_workspace_change OR ledger_unresumable THEN 'needs_attention'
                 WHEN rotated OR past_deadline OR exhausted THEN 'failed'
                 WHEN resuming_box THEN 'waiting_mcp_task'
                 ELSE 'queued' END::run_status AS next_status,
                 CASE WHEN exhaustion IS NOT NULL THEN 'resource_exhausted' WHEN rotated THEN 'tool_gateway_unavailable' WHEN past_deadline THEN 'deadline_exceeded' ELSE 'interrupted' END AS failure
             FROM due
         ), expired AS (
             UPDATE run r SET status = due.next_status,
                 attention = CASE WHEN due.next_status = 'needs_attention' THEN 'recovery_unsupported' END,
                 attention_at = CASE WHEN due.next_status = 'needs_attention' THEN clock_timestamp() END,
                 finished_at = CASE WHEN due.next_status IN ('failed', 'cancelled') THEN clock_timestamp() END,
                 failure_code = CASE WHEN due.next_status = 'failed' THEN due.failure END,
                 failure_reason = CASE WHEN due.next_status='failed' AND due.exhaustion IS NOT NULL THEN due.exhaustion WHEN due.next_status = 'failed' AND due.failure = 'deadline_exceeded' THEN 'deadline' END,
                 failure_message = CASE WHEN due.next_status = 'failed' THEN
                     CASE WHEN due.exhaustion IS NOT NULL THEN 'The execution reached its time limit.' WHEN due.rotated THEN 'The gateway registration changed.' WHEN due.past_deadline THEN 'The run exceeded its deadline.'
                          ELSE 'The run exceeded its automatic recovery limit.' END END,
                 recovery_count = recovery_count + (due.next_status IN ('queued','waiting_mcp_task') AND NOT due.graceful_release)::int,
                 graceful_release = false,
                 durable_fence = CASE WHEN due.protected THEN fence + 1 END,
                 fence = fence + 1, lease_owner = NULL, lease_expires_at = NULL,
                 gateway_write_in_flight = NULL,
                 box_mutation_in_flight = NULL,
                 last_event_seq = last_event_seq + 1 + (due.pending_tool IS NOT NULL AND due.next_status NOT IN ('queued','waiting_mcp_task'))::int,
                 updated_at = clock_timestamp()
             FROM resolved due WHERE (r.application_id, r.id) = (due.application_id, due.id)
             RETURNING r.application_id, r.id, r.last_event_seq, r.status, r.fence,
                       r.failure_code, r.failure_message, r.failure_reason, due.pending_tool, due.pending_write
         ), ended AS (
             UPDATE attempt a SET ended_at = clock_timestamp() FROM expired e
             WHERE a.run_id = e.id AND a.fence = e.fence - 1 AND a.ended_at IS NULL
         ), released AS (
             DELETE FROM provider_run_permit p USING expired e
             WHERE (p.application_id, p.run_id) = (e.application_id, e.id) AND p.fence < e.fence
         ), dispatched AS (
             INSERT INTO outbox (run_id, topic, eligible_at)
             SELECT id, 'run.dispatch', clock_timestamp() FROM expired WHERE status IN ('queued','waiting_mcp_task')
         ), unresolved AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                    jsonb_build_object('toolCallId', pending_tool,
                        'outcome', CASE WHEN pending_write OR status = 'needs_attention'
                                        THEN 'uncertain' ELSE 'failed' END)
             FROM expired WHERE pending_tool IS NOT NULL AND status NOT IN ('queued','waiting_mcp_task')
         )
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, last_event_seq,
                CASE status WHEN 'cancelled' THEN 'run.cancelled'
                            WHEN 'failed' THEN 'run.failed' ELSE 'status.changed' END,
                CASE status WHEN 'cancelled' THEN '{}'::jsonb
                            WHEN 'waiting_mcp_task' THEN jsonb_build_object('status','waiting','waitReason','box')
                            WHEN 'failed' THEN jsonb_build_object('failure',
                                jsonb_strip_nulls(jsonb_build_object('code', failure_code, 'message', failure_message, 'reason', failure_reason)))
                            ELSE jsonb_build_object('status', status) END
         FROM expired"
    ))
    .bind(adapter)
    .bind(application.map(|app| app.0))
    .bind(ledger).execute(executor)
    .await?;
    Ok(written.rows_affected())
}

// The due selectors lock compatible roots before locking runs. Retire the
// corresponding slots in the same transaction as the terminal events.
async fn retire_maintenance(
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    rows: Vec<(Uuid, Uuid)>,
) -> Result<u64, StoreError> {
    let count = rows.len() as u64;
    for (app, id) in rows {
        crate::session::session_history::finish_wait(&mut tx, ApplicationId(app), RunId(id))
            .await?;
        if let Some(guard) = Guard::lock(&mut tx, ApplicationId(app), RunId(id)).await? {
            guard.retire(&mut tx).await?;
        }
    }
    tx.commit().await?;
    Ok(count)
}

pub async fn expire_queued_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
    max_queue_ms: i32,
) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    let written = query_as::<_, (Uuid, Uuid)>(concat!(
        "WITH due AS (SELECT r.application_id, r.id, workflow_deadline(w.deadline_at,w.paused_budget) <= statement_timestamp() AS expired
         FROM run r LEFT JOIN workflow w ON (w.application_id, w.id) = (r.application_id, r.workflow_id)",
        eligible_profile!(),
        "AND r.status = 'queued' AND r.step_sequence = 0 AND r.execution_deadline_at IS NULL
         AND r.execution_policy_version = $4
         -- CASE fixes the order: a claim skips a locked root, so only a due run may lock its root.
         AND CASE WHEN workflow_deadline(w.deadline_at,w.paused_budget) <= statement_timestamp() OR r.created_at <= clock_timestamp() - ",
        queue_timeout_ms!("$3"),
        " * interval '1 ms' THEN EXISTS (
               SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
               AND e.ledger_format=2 AND e.state='open' AND e.wall_deadline_at>statement_timestamp()
               FOR NO KEY UPDATE SKIP LOCKED) ELSE false END
         ORDER BY r.created_at, r.id LIMIT 100 FOR NO KEY UPDATE OF r SKIP LOCKED
         ), expired AS (
             UPDATE run r SET status = 'failed',
                 failure_code = CASE WHEN due.expired THEN 'deadline_exceeded' ELSE 'queue_timeout' END,
                 failure_reason = CASE WHEN due.expired THEN 'deadline' END,
                 failure_message = CASE WHEN due.expired THEN 'The run exceeded its deadline.'
                                        ELSE 'The run waited in the queue for too long.' END,
                 finished_at = clock_timestamp(), last_event_seq = last_event_seq + 1,
                 updated_at = clock_timestamp()
             FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)
             RETURNING r.application_id, r.id, r.last_event_seq, r.failure_code, r.failure_message, r.failure_reason
         ), consumed AS (
             DELETE FROM outbox o USING expired e WHERE o.run_id = e.id AND o.topic = 'run.dispatch'
         ), events AS (
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, last_event_seq, 'run.failed',
                jsonb_build_object('failure', jsonb_strip_nulls(jsonb_build_object('code', failure_code, 'message', failure_message, 'reason', failure_reason)))
         FROM expired
         ) SELECT application_id,id FROM expired"
    ))
    .bind(ADAPTER)
    .bind(application.map(|app| app.0))
    .bind(max_queue_ms)
    .bind(AUTHORITY)
    .fetch_all(&mut *tx)
    .await?;
    retire_maintenance(tx, written).await
}

/// Fails queued box runs whose deadline exceeds what every live worker's launcher
/// can host. Without any published box capacity nothing is failed, and such runs
/// wait for the queue timeout as before.
pub async fn fail_unhostable_box_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    let written = query_as::<_, (Uuid, Uuid)>(concat!(
        "WITH hostable AS (
             SELECT max(box_max_run_ms) AS max_run_ms,
                    bool_or(box_named_network) FILTER (WHERE box_max_run_ms IS NOT NULL) AS named_network
             FROM worker_registration
             WHERE expires_at > clock_timestamp() AND NOT draining AND adapters ? $1
         ), due AS (
             SELECT r.application_id, r.id, ", box_lifetime_ms!(), " <= (SELECT max_run_ms FROM hostable) AS lasts,
                    parked_tool_call(r.application_id, r.id) AS tool_call_id,
                    EXISTS (SELECT FROM gateway_operation o
                            WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                              AND o.state = 'task_pending') AS unresolved
             FROM run r",
        eligible_profile!(),
        "AND r.execution_policy_version = $3
         AND (r.status = 'queued' OR (r.status='waiting_mcp_task' AND r.box_wait_tool_call_id IS NOT NULL))
         -- CASE fixes the order: a claim skips a locked root, so only a due run may lock its root.
         AND CASE WHEN ", needs_box!(), "
              AND (", box_lifetime_ms!(), " > (SELECT max_run_ms FROM hostable)
                   OR (s.execution_policy ? 'network' AND NOT (SELECT named_network FROM hostable)))
              THEN EXISTS (
               SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
               AND e.ledger_format=2 AND e.state='open' AND e.wall_deadline_at>statement_timestamp()
               FOR NO KEY UPDATE SKIP LOCKED) ELSE false END
         ORDER BY r.created_at, r.id LIMIT 100 FOR NO KEY UPDATE OF r SKIP LOCKED
         ), failed AS (
             UPDATE run r SET
                 status = CASE WHEN due.unresolved THEN 'needs_attention'::run_status
                               ELSE 'failed'::run_status END,
                 failure_code = CASE WHEN NOT due.unresolved THEN 'unsupported_capability' END,
                 failure_message = CASE WHEN due.unresolved THEN NULL
                     WHEN due.lasts THEN 'No worker offers a sandbox with named network hosts.'
                     ELSE 'No worker offers a sandbox that lasts as long as the run''s deadline.' END,
                 attention = CASE WHEN due.unresolved THEN 'recovery_unsupported' END,
                 attention_at = CASE WHEN due.unresolved THEN clock_timestamp() END,
                 finished_at = CASE WHEN NOT due.unresolved THEN clock_timestamp() END,
                 fence = r.fence + (due.tool_call_id IS NOT NULL)::int,
                 last_event_seq = r.last_event_seq + 1 + (due.tool_call_id IS NOT NULL)::int,
                 updated_at = clock_timestamp()
             FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)
             RETURNING r.application_id, r.id, r.last_event_seq, r.status, r.failure_code,
                       r.failure_message, due.tool_call_id, due.unresolved, r.fence
         ), stopped_wait AS (
             UPDATE run_partial_turn p SET fence=f.fence FROM failed f
             WHERE f.tool_call_id IS NOT NULL AND (p.application_id,p.run_id,p.fence)=(f.application_id,f.id,f.fence-1)
         ), consumed AS (
             DELETE FROM outbox o USING failed f WHERE o.run_id = f.id AND o.topic = 'run.dispatch'
         ), closed AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                    jsonb_build_object('toolCallId', tool_call_id,
                        'outcome', CASE WHEN unresolved THEN 'uncertain' ELSE 'failed' END)
             FROM failed WHERE tool_call_id IS NOT NULL
         ), events AS (
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, last_event_seq,
                CASE WHEN status = 'failed' THEN 'run.failed' ELSE 'status.changed' END,
                CASE WHEN status = 'failed'
                     THEN jsonb_build_object('failure', jsonb_build_object(
                              'code', failure_code, 'message', failure_message))
                     ELSE '{\"status\":\"needs_attention\"}'::jsonb END
         FROM failed
         ) SELECT application_id,id FROM failed"
    ))
    .bind(ADAPTER)
    .bind(application.map(|app| app.0))
    .bind(AUTHORITY)
    .fetch_all(&mut *tx)
    .await?;
    retire_maintenance(tx, written).await
}

pub async fn expire_parked_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    let written = query_as::<_, (Uuid, Uuid)>(
        "WITH due AS (
             SELECT r.application_id, r.id, r.fence
             FROM run r JOIN application a ON a.id = r.application_id
             WHERE ($1::uuid IS NULL OR r.application_id = $1)
               AND r.execution_policy_version = $3
               AND r.status = 'needs_attention'
               -- CASE fixes the order: a claim skips a locked root, so only a due run may lock its root.
               AND CASE WHEN r.attention_at < now() - make_interval(hours => a.attention_timeout_hours)
               THEN EXISTS (
                    SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
                    AND e.ledger_format=2
                    FOR NO KEY UPDATE SKIP LOCKED) ELSE false END
             ORDER BY r.attention_at, r.id
             LIMIT $2 FOR NO KEY UPDATE OF r SKIP LOCKED
         ), expired AS (
             UPDATE run r SET status = 'failed', failure_code = 'attention_expired',
                 failure_message = 'Nobody decided what to do with the run in time.',
                 attention = NULL, attention_at = NULL,
                 finished_at = now(), updated_at = now(), last_event_seq = r.last_event_seq + 1
             FROM due
             WHERE (r.application_id, r.id, r.fence) = (due.application_id, due.id, due.fence)
               AND r.status = 'needs_attention'
             RETURNING r.application_id, r.id, r.last_event_seq, r.failure_code, r.failure_message
         ), events AS (
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, last_event_seq, 'run.failed',
                jsonb_build_object('failure', jsonb_build_object('code', failure_code, 'message', failure_message))
         FROM expired
         ) SELECT application_id,id FROM expired",
    )
    .bind(application.map(|app| app.0))
    .bind(i64::from(limit))
    .bind(AUTHORITY)
    .fetch_all(&mut *tx)
    .await?;
    retire_maintenance(tx, written).await
}
