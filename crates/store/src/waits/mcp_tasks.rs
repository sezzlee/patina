//! Runs parked on an external MCP server's task.
//!
//! A run whose tool call became a task saves its turn and the task id, and leaves `running`:
//! its worker slot, provider permits and sandbox go back, while its session, gateway token and
//! place in the application's quotas stay. A worker's task supervisor polls the task under a
//! claim and queues the run again once the task has something for it; the resumed run takes the
//! saved turn and what the task produced, and carries on. Both are sealed to their run, and the
//! run forgets them when it ends.

mod park;
mod poll;
mod questions;
mod resume;
mod server;

pub use super::checkpoint::WorkflowResume;
pub use super::parking::Parked;
pub use park::{Destination, Park, park, park_call, park_call_with_history, reject_workflow};
pub use poll::{Poll, Recorded, record_poll, report_progress};
pub use questions::{Asking, TaskAnswers, answers, ask};
pub use resume::{Resume, take_resume};
pub use server::{TaskServer, TaskServerLookup, task_server};

use std::time::Duration;

use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, RunId};
use sqlx::{FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::termination::end_parked_runs_sql;
use crate::StoreError;
use crate::waits::checkpoint::{TASK_ID, aad, key};

const MAX_INTERVAL_MS: i64 = 365 * 24 * 60 * 60 * 1000;

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis())
        .unwrap_or(MAX_INTERVAL_MS)
        .min(MAX_INTERVAL_MS)
}

/// A parked run's task, claimed by one supervisor until `claim_until`.
#[derive(Debug)]
pub struct TaskClaim {
    pub application_id: ApplicationId,
    pub run_id: RunId,
    pub tool_call_id: Uuid,
    pub server_id: Uuid,
    pub task_id: Zeroizing<String>,
    pub generation: i64,
    /// When the task or the run runs out of time, whichever is first.
    pub poll_until: DateTime<Utc>,
    /// Consecutive transient poll failures recorded before this claim.
    pub poll_failures: u16,
    /// The run ended while the task worked: ask the server to cancel it, then `forget` it.
    pub cancel: bool,
    /// A round of the task's questions waits for the end user's answers.
    pub asking: bool,
    /// An earlier claim consumed the answers but never confirmed the update.
    pub answer_update_pending: bool,
}

#[derive(FromRow)]
struct ClaimRow {
    application_id: Uuid,
    run_id: Uuid,
    tool_call_id: Uuid,
    server_id: Uuid,
    sealed_task_id: String,
    claim_generation: i64,
    poll_until: DateTime<Utc>,
    poll_failures: i16,
    cancel: bool,
    asking: bool,
    answer_update_pending: bool,
}

/// Claims up to `limit` tasks that are due a poll or a cancel, oldest first, skipping those
/// another supervisor holds. Tasks left to cancel whose time is up are forgotten first, and any
/// claimed row whose task id cannot be opened is ended or deleted without blocking the batch.
///
/// # Errors
/// Returns an error when the database fails or the grant key is missing.
pub async fn claim_due(
    pool: &PgPool,
    application: Option<ApplicationId>,
    owner: &str,
    limit: i64,
    hold: Duration,
) -> Result<Vec<TaskClaim>, StoreError> {
    query(
        "DELETE FROM run_mcp_task t WHERE phase = 'cancelling' AND expires_at <= clock_timestamp()
           AND EXISTS (SELECT FROM run r WHERE (r.application_id,r.id)=(t.application_id,t.run_id)
                       AND r.execution_policy_version = $2 AND EXISTS(SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id) AND e.ledger_format=2))
           AND ($1::uuid IS NULL OR application_id = $1)",
    )
    .bind(application.map(|app| app.0))
    .bind(crate::execution::fleet::AUTHORITY)
    .execute(pool)
    .await?;
    let key = key()?;
    let rows: Vec<ClaimRow> = query_as(
        "WITH due AS (
             SELECT t.application_id, t.run_id FROM run_mcp_task t
             JOIN run r ON (r.application_id, r.id) = (t.application_id, t.run_id)
             WHERE t.next_poll_at <= clock_timestamp() AND r.execution_policy_version = $5 AND EXISTS(SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id) AND e.ledger_format=2)
               AND (t.claim_until IS NULL OR t.claim_until <= clock_timestamp())
               AND ((t.phase = 'working' AND r.status = 'waiting_mcp_task'
                     AND r.cancel_requested_at IS NULL
                     AND (r.execution_deadline_at > clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL)))
                    OR t.phase = 'cancelling')
               AND ($1::uuid IS NULL OR t.application_id = $1)
             ORDER BY t.next_poll_at, t.run_id LIMIT $3
             FOR NO KEY UPDATE OF t SKIP LOCKED
         )
         UPDATE run_mcp_task t
            SET claim_owner = $2, claim_until = clock_timestamp() + $4 * interval '1 ms',
                claim_generation = t.claim_generation + 1
           FROM due, run r
          WHERE (t.application_id, t.run_id) = (due.application_id, due.run_id)
            AND (r.application_id, r.id) = (t.application_id, t.run_id)
          RETURNING t.application_id, t.run_id, t.tool_call_id, t.server_id, t.sealed_task_id,
                    t.claim_generation, t.poll_failures, t.phase = 'cancelling' AS cancel,
                    r.wait_generation IS NOT NULL AS asking, t.answer_update_pending,
                    CASE WHEN t.phase = 'cancelling' THEN t.expires_at
                         ELSE coalesce(least(t.expires_at, r.execution_deadline_at), t.created_at + interval '24 hours')
                    END AS poll_until",
    )
    .bind(application.map(|app| app.0))
    .bind(owner)
    .bind(limit)
    .bind(millis(hold))
    .bind(crate::execution::fleet::AUTHORITY)
    .fetch_all(pool)
    .await?;
    let mut claims = Vec::with_capacity(rows.len());
    for row in rows {
        let app = ApplicationId(row.application_id);
        let run = RunId(row.run_id);
        if let Ok(task_id) = key.open(&row.sealed_task_id, aad(app, run, TASK_ID).as_bytes()) {
            claims.push(TaskClaim {
                task_id,
                application_id: app,
                run_id: run,
                tool_call_id: row.tool_call_id,
                server_id: row.server_id,
                generation: row.claim_generation,
                poll_until: row.poll_until,
                poll_failures: u16::try_from(row.poll_failures).unwrap_or(0),
                cancel: row.cancel,
                asking: row.asking,
                answer_update_pending: row.answer_update_pending,
            });
        } else {
            tracing::warn!(
                application_id = %app.0,
                run_id = %run.0,
                tool_call_id = %row.tool_call_id,
                cancel = row.cancel,
                "mcp task id could not be opened; ending task"
            );
            if end_unreadable_task(pool, &row, owner).await.is_err() {
                tracing::warn!(run_id = %run.0, "unreadable MCP task cleanup failed");
            }
        }
    }
    Ok(claims)
}

async fn end_unreadable_task(pool: &PgPool, row: &ClaimRow, owner: &str) -> Result<(), StoreError> {
    if row.cancel {
        query(
            "DELETE FROM run_mcp_task
              WHERE (application_id, run_id) = ($1, $2) AND phase = 'cancelling'
                AND claim_owner = $3 AND claim_generation = $4
                AND claim_until > clock_timestamp()",
        )
        .bind(row.application_id)
        .bind(row.run_id)
        .bind(owner)
        .bind(row.claim_generation)
        .execute(pool)
        .await?;
        return Ok(());
    }
    let mut tx = pool.begin().await?;
    let run: Option<Uuid> = query_scalar(
        "SELECT id FROM run WHERE (application_id, id) = ($1, $2)
           AND status IN ('waiting_mcp_task', 'queued') FOR NO KEY UPDATE",
    )
    .bind(row.application_id)
    .bind(row.run_id)
    .fetch_optional(&mut *tx)
    .await?;
    if run.is_none() {
        return Ok(());
    }
    let ended = query(end_parked_runs_sql!(
        "SELECT r.application_id, r.id, t.tool_call_id,
                EXISTS (SELECT FROM gateway_operation o
                        WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                          AND o.state = 'task_pending') AS unresolved
         FROM run r
         JOIN run_mcp_task t ON (t.application_id, t.run_id) = (r.application_id, r.id)
         WHERE (r.application_id, r.id) = ($1, $2)
           AND r.status IN ('waiting_mcp_task', 'queued')
           AND t.phase = 'working' AND t.claim_owner = $3 AND t.claim_generation = $4
           AND t.claim_until > clock_timestamp()
         FOR NO KEY UPDATE OF t",
        "internal",
        "The parked MCP task could not be opened."
    ))
    .bind(row.application_id)
    .bind(row.run_id)
    .bind(owner)
    .bind(row.claim_generation)
    .execute(&mut *tx)
    .await?;
    if ended.rows_affected() > 0 {
        crate::session::session_history::finish_wait(
            &mut tx,
            ApplicationId(row.application_id),
            RunId(row.run_id),
        )
        .await?;
        // Delete any cancelling row left by clear_run_parked_turn: its task id cannot be opened.
        query("DELETE FROM run_mcp_task WHERE (application_id, run_id) = ($1, $2)")
            .bind(row.application_id)
            .bind(row.run_id)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Forgets a task the supervisor asked the server to cancel, under the claim it was asked with.
///
/// # Errors
/// Returns an error when the database fails.
pub async fn forget(pool: &PgPool, claim: &TaskClaim, owner: &str) -> Result<bool, StoreError> {
    let deleted = query(
        "DELETE FROM run_mcp_task
          WHERE (application_id, run_id) = ($1, $2) AND phase = 'cancelling'
            AND claim_owner = $3 AND claim_generation = $4
            AND claim_until > clock_timestamp()",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(owner)
    .bind(claim.generation)
    .execute(pool)
    .await?;
    Ok(deleted.rows_affected() == 1)
}
