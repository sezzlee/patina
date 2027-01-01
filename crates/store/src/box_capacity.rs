use crate::run::fence::RunFence;

pub(crate) mod hosting;
pub(crate) mod preparation;

pub use hosting::*;
pub use preparation::BOX_PREPARE_TIMEOUT_MS;

// Minimum useful run time on a host when the caller supplied no deadline.
macro_rules! lease_slice_ms {
    () => {
        600000
    };
}
pub(crate) use lease_slice_ms;
pub const LEASE_SLICE_MS: i32 = lease_slice_ms!();

// Durable demand follows this run through subsequent parks and lease recovery.
macro_rules! needs_box {
    () => {
        "((coalesce(p.settings->>'sandboxMode','off') = 'always'
            OR (coalesce(p.settings->>'sandboxMode','off') = 'on_demand' AND r.box_demanded_at IS NOT NULL))
           AND r.tool_overrides->>'native' IS DISTINCT FROM 'none')"
    };
}

pub(crate) use needs_box;

// Only a caller's deadline has to fit in one lease. Any other run is handed
// over when its lease ends, so its host only has to offer a useful minimum.
macro_rules! box_lifetime_ms {
    () => {
        concat!(
            "COALESCE(LEAST(ceil(extract(epoch FROM r.execution_deadline_at - statement_timestamp()) * 1000),
                CASE WHEN r.deadline_ms IS NULL THEN ", $crate::box_capacity::lease_slice_ms!(), " END),
             r.deadline_ms, ", $crate::box_capacity::lease_slice_ms!(), ")"
        )
    };
}
pub(crate) use box_lifetime_ms;

pub async fn release_box_preparation(
    pool: &sqlx::PgPool,
    candidate: &BoxCandidate,
) -> Result<(), crate::StoreError> {
    let run = candidate.identity;
    let mut tx = pool.begin().await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE run SET box_preparation_id = NULL, box_preparation_expires_at = NULL
         WHERE application_id = $1 AND id = $2 AND fence = $3 - 1 AND box_preparation_id = $4",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(candidate.preparation_id)
    .execute(&mut *tx)
    .await?;
    guard.release_preparation(&mut tx, candidate).await?;
    tx.commit().await?;
    Ok(())
}

/// Count a failed startup and release its reservation atomically.
pub async fn record_box_start_failure(
    pool: &sqlx::PgPool,
    candidate: &BoxCandidate,
) -> Result<(), crate::StoreError> {
    let run = candidate.identity;
    let mut tx = pool.begin().await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(());
    };
    sqlx::query(
        "WITH target AS (
            SELECT r.application_id, r.id,
                parked_tool_call(r.application_id, r.id) AS tool_call_id,
                EXISTS (SELECT FROM gateway_operation o
                        WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                          AND o.state = 'task_pending') AS unresolved
            FROM run r
            WHERE r.application_id = $1 AND r.id = $2 AND r.fence = $3 - 1
                AND r.box_preparation_id = $4 AND r.box_preparation_expires_at > clock_timestamp()
                AND (r.execution_deadline_at IS NULL OR r.execution_deadline_at > clock_timestamp())
                AND r.status IN ('queued','waiting_mcp_task') AND r.box_start_failures < 3
            FOR NO KEY UPDATE OF r
        ), failed AS (
            UPDATE run r SET box_start_failures = r.box_start_failures + 1,
                status = CASE WHEN r.box_start_failures < 2 THEN r.status
                              WHEN target.unresolved THEN 'needs_attention'::run_status
                              ELSE 'failed'::run_status END,
                failure_code = CASE WHEN r.box_start_failures = 2 AND NOT target.unresolved
                    THEN 'internal' END,
                failure_message = CASE WHEN r.box_start_failures = 2 AND NOT target.unresolved
                    THEN 'The sandbox failed to start after three attempts.' END,
                attention = CASE WHEN r.box_start_failures = 2 AND target.unresolved
                    THEN 'recovery_unsupported' END,
                attention_at = CASE WHEN r.box_start_failures = 2 AND target.unresolved
                    THEN clock_timestamp() END,
                finished_at = CASE WHEN r.box_start_failures = 2 AND NOT target.unresolved
                    THEN clock_timestamp() END,
                fence = r.fence + (r.box_start_failures = 2 AND target.tool_call_id IS NOT NULL)::int,
                last_event_seq = r.last_event_seq
                    + (r.box_start_failures = 2)::int
                    + (r.box_start_failures = 2 AND target.tool_call_id IS NOT NULL)::int,
                box_preparation_id = NULL, box_preparation_expires_at = NULL,
                updated_at = clock_timestamp()
            FROM target WHERE (r.application_id, r.id) = (target.application_id, target.id)
            RETURNING r.application_id, r.id, r.status, r.failure_code, r.failure_message,
                r.last_event_seq, target.tool_call_id, target.unresolved
        ), remove_dispatch AS (
            DELETE FROM outbox o USING failed f
            WHERE o.run_id = f.id AND o.topic = 'run.dispatch'
                AND f.status IN ('failed', 'needs_attention')
        ), closed AS (
            INSERT INTO run_event (application_id, run_id, seq, type, payload)
            SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                jsonb_build_object('toolCallId', tool_call_id,
                    'outcome', CASE WHEN unresolved THEN 'uncertain' ELSE 'failed' END)
            FROM failed
            WHERE status IN ('failed', 'needs_attention') AND tool_call_id IS NOT NULL
        )
        INSERT INTO run_event (application_id, run_id, seq, type, payload)
        SELECT application_id, id, last_event_seq,
            CASE WHEN status = 'failed' THEN 'run.failed' ELSE 'status.changed' END,
            CASE WHEN status = 'failed'
                 THEN jsonb_build_object('failure', jsonb_build_object(
                          'code', failure_code, 'message', failure_message))
                 ELSE '{\"status\":\"needs_attention\"}'::jsonb END
        FROM failed WHERE status IN ('failed', 'needs_attention')",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(candidate.preparation_id)
    .execute(&mut *tx)
    .await?;
    guard.release_preparation(&mut tx, candidate).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn record_operation(
    pool: &sqlx::PgPool,
    run: RunFence,
    trivial: bool,
) -> Result<(), crate::StoreError> {
    sqlx::query("UPDATE run SET box_operations=box_operations+1, box_trivial_v1=box_trivial_v1+$4::bool::int,
                 box_demanded_at=coalesce(box_demanded_at,clock_timestamp())
                 WHERE (application_id,id,fence)=($1,$2,$3) AND status='running' AND box_attached_fence=fence
                   AND lease_expires_at>clock_timestamp()")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(trivial)
        .execute(pool).await?;
    Ok(())
}
