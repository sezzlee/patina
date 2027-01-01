use patina_contracts::v1::ContextCompaction;
use serde_json::Value;
use sqlx::{PgPool, query, query_scalar};
use uuid::Uuid;

use super::lease::LeaseState;
use crate::{
    StoreError,
    ledger::Guard,
    run::fence::{RunFence, lock_run_fence},
};

pub async fn append_run_event(
    pool: &PgPool,
    run: RunFence,
    event_type: &str,
    payload: &Value,
) -> Result<LeaseState, StoreError> {
    append_event(pool, run, event_type, payload, None, false).await
}

/// What the worker does with a requested call. A rejected one is answered without running.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ToolDispatch {
    ReadOnly,
    Mutation,
    Rejected,
}

pub async fn append_rejected_tool(
    pool: &PgPool,
    run: RunFence,
    payload: &Value,
) -> Result<LeaseState, StoreError> {
    append_event(pool, run, "tool.requested", payload, None, true).await
}

pub async fn append_context_compaction(
    pool: &PgPool,
    run: RunFence,
    compaction: &ContextCompaction,
) -> Result<LeaseState, StoreError> {
    let payload = serde_json::to_value(compaction)?;
    append_run_event(pool, run, "context.compacted", &payload).await
}

pub enum BoxMutationEvent {
    Requested,
    Completed { uncertain: bool },
}

/// The request event already exists. Arm its mutation marker only under the new, attached fence.
pub async fn begin_resumed_box_call(
    pool: &PgPool,
    run: RunFence,
    call: Uuid,
    dispatch: ToolDispatch,
) -> Result<LeaseState, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = Guard::for_fence(&mut tx, run).await? else {
        return Ok(LeaseState::FenceLost);
    };
    let mutation = dispatch == ToolDispatch::Mutation;
    let rejected = dispatch == ToolDispatch::Rejected;
    let name:Option<String>=query_scalar("SELECT payload->>'name' FROM run_event WHERE (application_id,run_id)=($1,$2) AND type='tool.requested' AND payload->>'toolCallId'=$3 ORDER BY seq DESC LIMIT 1")
          .bind(run.application_id.0).bind(run.run_id.0).bind(call.to_string()).fetch_optional(&mut *tx).await?;
    if name.is_none_or(|n| {
        !(guard.permits_tool(&n, mutation) || rejected && guard.permits_tool(&n, true))
    }) {
        return Ok(LeaseState::CancelRequested);
    }
    let cancelled: Option<bool> = query_scalar(
        "UPDATE run SET box_mutation_in_flight = CASE WHEN $5 AND cancel_requested_at IS NULL THEN $4 END
         WHERE (application_id,id,fence)=($1,$2,$3) AND status='running'
           AND box_attached_fence=fence AND box_mutation_in_flight IS NULL
           AND box_wait_tool_call_id=$4 AND box_resume_consumed
           AND lease_expires_at>clock_timestamp() AND (execution_deadline_at>clock_timestamp() OR (execution_deadline_at IS NULL AND paused_budget IS NULL))
         RETURNING cancel_requested_at IS NOT NULL")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(call).bind(mutation)
        .fetch_optional(&mut *tx).await?;
    if !guard.permits(&mut tx, run).await? {
        return Ok(LeaseState::CancelRequested);
    }
    tx.commit().await?;
    Ok(cancelled.into())
}

/// Commit the original request's completion and replay slot together. Until
/// then recovery either keeps the request open or fences an unknown write.
pub async fn complete_resumed_call(
    pool: &PgPool,
    run: RunFence,
    box_call: Option<Uuid>,
    job: Option<super::jobs::JobCall>,
    event: &Value,
    result: &Value,
) -> Result<crate::run::run_steps::AppendStep, StoreError> {
    use crate::run::run_steps::{AppendStep, StepKind, append_locked};
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    // While idle, mirror one open job in the legacy mutation slot so
    // previous-release recovery also fences the run during a rolling upgrade.
    let written = query(
        "WITH completed AS (
            UPDATE run SET box_wait_tool_call_id=NULL, box_wait_fence=NULL, wait_generation=NULL,
                box_resume_consumed=false, box_mutation_in_flight=COALESCE($7::uuid,
                    (SELECT tool_call_id FROM box_job WHERE (application_id,run_id)=($1,$2)
                        AND final_status IS NULL LIMIT 1)),
                last_event_seq=last_event_seq+1, updated_at=clock_timestamp()
            WHERE (application_id,id,fence)=($1,$2,$3) AND status='running'
              AND box_wait_tool_call_id IS NOT DISTINCT FROM $4
              AND ($4 IS NULL OR (box_resume_consumed AND box_attached_fence=fence))
              AND (CASE WHEN $6::uuid IS NOT NULL THEN box_mutation_in_flight=$6
                ELSE box_mutation_in_flight IS NULL OR box_mutation_in_flight=$4
                OR EXISTS (SELECT FROM box_job j WHERE (j.application_id,j.run_id,j.tool_call_id)=($1,$2,run.box_mutation_in_flight)
                    AND j.final_status IS NULL) END)
              AND lease_expires_at>clock_timestamp()
            RETURNING last_event_seq
         ) INSERT INTO run_event(application_id,run_id,seq,type,payload)
            SELECT $1,$2,last_event_seq,'tool.completed',$5 FROM completed",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(box_call)
    .bind(event)
    .bind(job.as_ref().map(|j| j.id))
    .bind(job.as_ref().and_then(|j| j.started.map(|_| j.id)))
    .execute(&mut *tx)
    .await?;
    if written.rows_affected() == 0 {
        return Ok(AppendStep::FenceLost);
    }
    if let Some(super::jobs::JobCall {
        id,
        started: Some(number),
    }) = job
    {
        query(
            "INSERT INTO box_job(application_id,run_id,fence,tool_call_id,number)
             VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(id)
        .bind(number)
        .execute(&mut *tx)
        .await?;
    }
    let saved = append_locked(&mut tx, run, StepKind::ToolResult, result).await?;
    if !matches!(saved, AppendStep::FenceLost) {
        tx.commit().await?;
    }
    Ok(saved)
}

pub async fn append_box_mutation_event(
    pool: &PgPool,
    run: RunFence,
    operation: Uuid,
    event: BoxMutationEvent,
    payload: &Value,
) -> Result<LeaseState, StoreError> {
    let (event_type, change) = match event {
        BoxMutationEvent::Requested => ("tool.requested", Some((operation, true))),
        BoxMutationEvent::Completed { uncertain } => {
            ("tool.completed", (!uncertain).then_some((operation, false)))
        }
    };
    append_event(pool, run, event_type, payload, change, false).await
}

async fn append_event(
    pool: &PgPool,
    run: RunFence,
    event_type: &str,
    payload: &Value,
    box_mutation: Option<(Uuid, bool)>,
    rejected: bool,
) -> Result<LeaseState, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = Guard::for_fence(&mut tx, run).await? else {
        return Ok(LeaseState::FenceLost);
    };
    lock_run_fence(&mut tx, run).await?;
    let usage = (event_type == "usage.reported").then_some(payload);

    let cancelled: Option<bool> = query_scalar(
        "WITH skipped AS (
             SELECT TRUE AS cancelled FROM run WHERE (application_id, id, fence) = ($1, $2, $3)
               AND status = 'running' AND lease_expires_at > clock_timestamp()
               AND $4 IN ('text.started', 'text.delta', 'text.completed')
               AND cancel_requested_at IS NOT NULL
         ), allocated AS (
             UPDATE run SET last_event_seq = last_event_seq + 1, updated_at = clock_timestamp(),
                 input_tokens = CASE WHEN report.observation IS NOT NULL THEN report.input_tokens
                     ELSE COALESCE(report.input_tokens, run.input_tokens) END,
                 output_tokens = CASE WHEN report.observation IS NOT NULL THEN report.output_tokens
                     ELSE COALESCE(report.output_tokens, run.output_tokens) END,
                 usage_observation = COALESCE(report.observation, run.usage_observation),
                 box_mutation_in_flight = CASE
                     WHEN $8 AND cancel_requested_at IS NULL THEN $7
                     WHEN NOT $8 AND box_mutation_in_flight = $7 THEN
                        (SELECT tool_call_id FROM box_job WHERE (application_id,run_id)=($1,$2)
                            AND final_status IS NULL LIMIT 1)
                     ELSE box_mutation_in_flight END
             FROM (SELECT ($6::jsonb #>> '{usage,inputTokens}')::int AS input_tokens,
                          ($6::jsonb #>> '{usage,outputTokens}')::int AS output_tokens,
                          NULLIF($6::jsonb #> '{usage,observation}', 'null'::jsonb) AS observation) report
             WHERE application_id = $1 AND id = $2 AND fence = $3
               AND status = 'running' AND lease_expires_at > clock_timestamp() AND NOT EXISTS (SELECT 1 FROM skipped)
             RETURNING application_id, last_event_seq, cancel_requested_at IS NOT NULL AS cancelled
         ), inserted AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, $2, last_event_seq, $4,
                    $5
             FROM allocated
             RETURNING (SELECT cancelled FROM allocated) AS cancelled
         )
         SELECT cancelled FROM inserted UNION ALL SELECT cancelled FROM skipped",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(event_type)
    .bind(payload)
    .bind(usage)
    .bind(box_mutation.map(|(id, _)| id))
    .bind(box_mutation.is_some_and(|(_, requested)| requested))
    .fetch_optional(&mut *tx)
    .await?;
    if cancelled.is_some() {
        crate::run::evidence::record_intervention(&mut tx, run, event_type, payload).await?;
        let mutation = matches!(box_mutation, Some((_, true)));
        if mutation || event_type == "tool.requested" {
            let name = payload["name"].as_str().unwrap_or_default();
            let allowed = (guard.permits_tool(name, mutation)
                || rejected && guard.permits_tool(name, true))
                && guard.permits(&mut tx, run).await?;
            if !allowed {
                return Ok(LeaseState::CancelRequested);
            }
        }
        tx.commit().await?;
    }
    Ok(cancelled.into())
}
