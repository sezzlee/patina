//! Fenced writes to the execution ledger. The run row serializes sequence allocation and
//! recovery, so recovery observes either the entire boundary or the preceding one.

use serde_json::Value;
use sqlx::{Executor, PgConnection, PgPool, Postgres, query, query_as};

use crate::{
    StoreError,
    run::fence::{RunFence, lock_run_fence},
};

#[derive(Debug, Clone, Copy)]
pub enum StepKind {
    ContextPreparation,
    CompactionResponse,
    ModelRequest,
    RequestSnapshot,
    ModelResponse,
    ToolIntent,
    ToolResult,
    LocalWorkspaceChange,
    Park,
    Resume,
}

impl StepKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ContextPreparation => "context_preparation",
            Self::CompactionResponse => "compaction_response",
            Self::ModelRequest => "model_request",
            Self::RequestSnapshot => "request_snapshot",
            Self::ModelResponse => "model_response",
            Self::ToolIntent => "tool_intent",
            Self::ToolResult => "tool_result",
            Self::LocalWorkspaceChange => "local_workspace_change",
            Self::Park => "park",
            Self::Resume => "task_resume",
        }
    }
}

#[derive(Debug, sqlx::FromRow)]
pub struct RunStep {
    pub format: i16,
    pub kind: String,
    pub payload: Value,
}

pub enum LoadSteps {
    Active(Vec<RunStep>),
    FenceLost,
}

/// JSON byte limit for one step, including any provider-opaque blocks.
pub const MAX_STEP_BYTES: i32 = 8 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum AppendStep {
    Committed,
    PayloadTooLarge,
    CancelRequested,
    FenceLost,
}

/// Reads the committed steps of a live claim in run order.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn load(pool: &PgPool, run: RunFence) -> Result<LoadSteps, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let live = query(
        "SELECT FROM run WHERE (application_id, id, fence) = ($1, $2, $3)
           AND status = 'running' AND lease_expires_at > clock_timestamp()",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    if live.is_none() {
        return Ok(LoadSteps::FenceLost);
    }
    let steps = query_as(
        "SELECT format, kind, payload FROM run_step
         WHERE (application_id, run_id) = ($1, $2)
           AND sequence >= COALESCE((
               SELECT sequence FROM run_step WHERE (application_id, run_id) = ($1, $2)
                 AND kind IN ('request_snapshot', 'park', 'task_resume')
               ORDER BY sequence DESC LIMIT 1
           ), 0)
         ORDER BY sequence",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(LoadSteps::Active(steps))
}

/// Cumulative usage may advance during a tool call without another parent request snapshot.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn reported_usage(pool: &PgPool, run: RunFence) -> Result<Option<Value>, StoreError> {
    Ok(sqlx::query_scalar(
        "SELECT usage_observation FROM run WHERE (application_id, id, fence) = ($1, $2, $3)
           AND status = 'running' AND lease_expires_at > clock_timestamp()
           AND usage_observation IS NOT NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(pool)
    .await?)
}

/// Appends a step and atomically transitions the outstanding mutation marker.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn append(
    pool: &PgPool,
    run: RunFence,
    kind: StepKind,
    payload: &Value,
) -> Result<AppendStep, StoreError> {
    if !matches!(kind, StepKind::ToolIntent) {
        return append_on(pool, run, kind, payload).await;
    }
    let mut tx = pool.begin().await?;
    let ledger = crate::ledger::Guard::for_fence(&mut tx, run).await?;
    let result = append_on(&mut *tx, run, kind, payload).await?;
    let Some(guard) = ledger else {
        return Ok(AppendStep::CancelRequested);
    };
    if !guard.permits(&mut tx, run).await? {
        return Ok(AppendStep::CancelRequested);
    }
    tx.commit().await?;
    Ok(result)
}

pub(crate) async fn append_locked(
    conn: &mut PgConnection,
    run: RunFence,
    kind: StepKind,
    payload: &Value,
) -> Result<AppendStep, StoreError> {
    append_on(conn, run, kind, payload).await
}

async fn append_on<'e>(
    executor: impl Executor<'e, Database = Postgres>,
    run: RunFence,
    kind: StepKind,
    payload: &Value,
) -> Result<AppendStep, StoreError> {
    let state: Option<(bool, bool)> = query_as(
        "WITH input AS (
             SELECT octet_length($5::jsonb::text) > $6 AS oversized
         ), advanced AS (
             UPDATE run SET step_sequence = step_sequence + 1,
                 ledger_unresumable = ledger_unresumable OR input.oversized,
                 step_mutation_pending = CASE
                     WHEN $4 = 'tool_intent' AND cancel_requested_at IS NULL THEN true
                     WHEN $4 IN ('tool_result', 'park') THEN false
                     ELSE step_mutation_pending END
             FROM input WHERE (application_id, id, fence) = ($1, $2, $3)
               AND status = 'running' AND lease_expires_at > clock_timestamp()
             RETURNING application_id, id, fence, step_sequence, cancel_requested_at, input.oversized
         ), written AS (
             INSERT INTO run_step (application_id, run_id, sequence, fence, format, kind, payload)
             SELECT application_id, id, step_sequence, fence,
                 CASE WHEN $4 IN ('request_snapshot', 'context_preparation', 'model_request')
                      THEN 2 ELSE 1 END, $4, $5 FROM advanced WHERE NOT oversized
         ), referenced AS (
             UPDATE run_result o SET referenced = true FROM advanced a
             WHERE (o.application_id, o.run_id, o.fence) = (a.application_id, a.id, a.fence)
               AND $4 = 'tool_result' AND o.published AND NOT o.referenced
               AND strpos(($5::jsonb)::text, '@results/' || o.name) > 0
         )
         SELECT cancel_requested_at IS NOT NULL, oversized FROM advanced",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(kind.as_str())
    .bind(payload)
    .bind(MAX_STEP_BYTES)
    .fetch_optional(executor)
    .await?;
    Ok(match state {
        None => AppendStep::FenceLost,
        Some((true, _)) => AppendStep::CancelRequested,
        Some((false, true)) => AppendStep::PayloadTooLarge,
        Some((false, false)) => AppendStep::Committed,
    })
}
