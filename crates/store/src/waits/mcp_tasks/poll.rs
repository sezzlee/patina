use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::{PgPool, query, query_scalar};

use super::{TaskClaim, millis};
use crate::StoreError;
use crate::waits::checkpoint::{OUTCOME, aad, key};
use crate::waits::wakeup::wake;

/// What one poll of a claimed task found.
pub enum Poll<'a> {
    /// Still working: poll again after `after`, replacing the task's expiry with the server's
    /// latest TTL (`None` clears any previous expiry).
    Working {
        after: Duration,
        expires_at: Option<DateTime<Utc>>,
    },
    /// Keep the existing expiry and poll the remote task again after `after`.
    Waiting { after: Duration },
    /// The server confirmed the update carrying the end user's answers.
    Answered { after: Duration },
    /// The poll failed for now: try again after `after`.
    Retry { after: Duration },
    /// The task has something for the run, which is queued to take it.
    Ready { outcome: &'a str },
}

#[derive(Debug, PartialEq, Eq)]
pub enum Recorded {
    Recorded,
    /// The claim was taken over, expired, or the run stopped waiting. Nothing was written.
    Stale,
}

/// Records a poll under the claim it was made with.
///
/// # Errors
/// Returns an error when the database fails or the grant key is missing.
pub async fn record_poll(
    pool: &PgPool,
    claim: &TaskClaim,
    owner: &str,
    found: Poll<'_>,
) -> Result<Recorded, StoreError> {
    let sealed = match found {
        Poll::Ready { outcome } => Some(key()?.seal(
            outcome,
            aad(claim.application_id, claim.run_id, OUTCOME).as_bytes(),
        )?),
        Poll::Working { .. }
        | Poll::Waiting { .. }
        | Poll::Answered { .. }
        | Poll::Retry { .. } => None,
    };
    let (after, set_expiry, expires_at, failed) = match found {
        Poll::Working { after, expires_at } => (after, true, expires_at, false),
        Poll::Waiting { after } | Poll::Answered { after } => (after, false, None, false),
        Poll::Retry { after } => (after, false, None, true),
        Poll::Ready { .. } => (Duration::ZERO, false, None, false),
    };
    let mut tx = pool.begin().await?;
    let ledger = crate::ledger::Guard::lock(&mut tx, claim.application_id, claim.run_id).await?;
    let run: Option<i32> = query_scalar(
        "SELECT fence FROM run
         WHERE (application_id, id) = ($1, $2) AND status = 'waiting_mcp_task'
           AND cancel_requested_at IS NULL AND paused_budget IS NULL
         FOR NO KEY UPDATE",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .fetch_optional(&mut *tx)
    .await?;
    if run.is_none() {
        return Ok(Recorded::Stale);
    }
    let updated = query(
        "UPDATE run_mcp_task
            SET phase = CASE WHEN $5::text IS NULL THEN 'working' ELSE 'ready' END,
                sealed_outcome = $5,
                expires_at = CASE WHEN $6 THEN $7 ELSE expires_at END,
                poll_failures = CASE WHEN $8 THEN LEAST(poll_failures + 1, 32767) ELSE 0 END,
                next_poll_at = clock_timestamp() + $9 * interval '1 ms',
                answer_update_pending = answer_update_pending AND NOT $10,
                claim_owner = NULL, claim_until = NULL
          WHERE (application_id, run_id) = ($1, $2) AND phase = 'working'
            AND claim_owner = $3 AND claim_generation = $4
            AND claim_until > clock_timestamp()",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(owner)
    .bind(claim.generation)
    .bind(sealed.as_deref())
    .bind(set_expiry)
    .bind(expires_at)
    .bind(failed)
    .bind(millis(after))
    .bind(matches!(found, Poll::Answered { .. }))
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Ok(Recorded::Stale);
    }
    if sealed.is_some() {
        wake(&mut tx, claim.application_id, claim.run_id).await?;
    }
    let Some(guard) = ledger else {
        return Ok(Recorded::Stale);
    };
    if !guard.sync_wait(&mut tx, claim.run_id, None).await? {
        return Ok(Recorded::Stale);
    }
    tx.commit().await?;
    Ok(Recorded::Recorded)
}

/// Publishes a task's status message as `mcp.progress`, at most once a second per task.
/// Returns false when it was too soon or the claim is no longer held.
///
/// # Errors
/// Returns an error when the database fails.
pub async fn report_progress(
    pool: &PgPool,
    claim: &TaskClaim,
    owner: &str,
    message: &str,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) =
        crate::ledger::Guard::lock(&mut tx, claim.application_id, claim.run_id).await?
    else {
        return Ok(false);
    };
    if guard.deadline(&mut tx).await?.is_none() {
        return Ok(false);
    }

    let locked: Option<i32> = query_scalar(
        "SELECT fence FROM run
         WHERE (application_id, id) = ($1, $2) AND status = 'waiting_mcp_task'
           AND cancel_requested_at IS NULL
         FOR NO KEY UPDATE",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .fetch_optional(&mut *tx)
    .await?;
    if locked.is_none() {
        return Ok(false);
    }
    let updated = query(
        "UPDATE run_mcp_task SET last_progress_at = clock_timestamp()
          WHERE (application_id, run_id) = ($1, $2) AND phase = 'working'
            AND claim_owner = $3 AND claim_generation = $4
            AND claim_until > clock_timestamp()
            AND (last_progress_at IS NULL
                 OR last_progress_at <= clock_timestamp() - interval '1 second')",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(owner)
    .bind(claim.generation)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Ok(false);
    }
    query(
        "WITH allocated AS (
             UPDATE run SET last_event_seq = last_event_seq + 1
             WHERE (application_id, id) = ($1, $2) AND status = 'waiting_mcp_task'
             RETURNING last_event_seq
         )
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT $1, $2, last_event_seq, 'mcp.progress', $3
         FROM allocated",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(json!({ "toolCallId": claim.tool_call_id, "progress": 0, "message": message }))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}
