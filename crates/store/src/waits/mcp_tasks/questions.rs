use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::TaskClaim;
use crate::StoreError;
use crate::run::fence::RunFence;
use crate::waits::parking::lock_input_workflow;
use crate::waits::run_inputs::rounds;

/// What a parked task asking the end user needs next.
#[derive(Debug, PartialEq, Eq)]
pub enum Asking {
    Parked,
    AlreadyAnswered,
    /// The run cannot ask: approvals are not forwarded, the rounds ran out, or the task expired.
    Refused,
    /// The claim expired, was taken over, or the run stopped waiting on this task.
    Stale,
}

/// Puts the task's new requests to the end user, under the claim. Requests already answered
/// for this task are not asked again, and a task asks at most four rounds.
///
/// # Errors
/// Returns an error when the database fails or no sealing key is configured.
pub async fn ask(
    pool: &PgPool,
    claim: &TaskClaim,
    owner: &str,
    requests: &[(String, patina_tools::mcp::Elicitation)],
    expires_at: Option<DateTime<Utc>>,
) -> Result<Asking, StoreError> {
    let mut tx = pool.begin().await?;
    let ledger = crate::ledger::Guard::lock(&mut tx, claim.application_id, claim.run_id).await?;
    if !lock_task_server(&mut tx, claim).await? {
        return Ok(Asking::Stale);
    }
    lock_input_workflow(&mut tx, claim.application_id, claim.run_id).await?;
    let fence: Option<i32> = query_scalar(
        "SELECT fence FROM run
         WHERE (application_id, id) = ($1, $2) AND status = 'waiting_mcp_task'
           AND cancel_requested_at IS NULL AND wait_generation IS NULL
         FOR NO KEY UPDATE",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(fence) = fence else {
        return Ok(Asking::Stale);
    };
    let row: Option<Uuid> = query_scalar(
        "UPDATE run_mcp_task SET expires_at = $5
         WHERE (application_id, run_id) = ($1, $2) AND phase = 'working'
           AND claim_owner = $3 AND claim_generation = $4
           AND claim_until > clock_timestamp() AND tool_call_id = $6 AND server_id = $7
         RETURNING tool_call_id",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(owner)
    .bind(claim.generation)
    .bind(expires_at)
    .bind(claim.tool_call_id)
    .bind(claim.server_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(call) = row else {
        return Ok(Asking::Stale);
    };
    let (rounds, answered): (i16, Vec<String>) = query_as(
        "SELECT count(DISTINCT wait_generation)::smallint, COALESCE(array_agg(request_key), '{}')
         FROM run_input WHERE (application_id, run_id, tool_call_id) = ($1, $2, $3)
           AND source = 'mcp_elicitation' AND round > 4",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(call)
    .fetch_one(&mut *tx)
    .await?;
    let fresh: Vec<_> = requests
        .iter()
        .filter(|(key, _)| !answered.contains(key))
        .cloned()
        .collect();
    if fresh.is_empty() {
        tx.commit().await?;
        return Ok(Asking::AlreadyAnswered);
    }
    let run = RunFence {
        application_id: claim.application_id,
        run_id: claim.run_id,
        fence,
    };
    let round = rounds::Round {
        tool_call_id: claim.tool_call_id,
        server_id: claim.server_id,
        // Rounds 1 to 4 belong to questions the call asked before it became a task.
        round: rounds + 5,
        requests: &fresh,
    };
    if rounds >= 4 || !rounds::open_in(&mut tx, run, &round, true).await? {
        return Ok(Asking::Refused);
    }
    let updated = query(
        "UPDATE run_mcp_task SET next_poll_at = 'infinity', claim_owner = NULL,
                claim_until = NULL, poll_failures = 0
          WHERE (application_id, run_id) = ($1, $2)
            AND claim_owner = $3 AND claim_generation = $4 AND claim_until > clock_timestamp()",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(owner)
    .bind(claim.generation)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Ok(Asking::Stale);
    }
    let Some(guard) = ledger else {
        return Ok(Asking::Stale);
    };
    if !guard.sync_wait(&mut tx, claim.run_id, None).await? {
        return Ok(Asking::Stale);
    }
    tx.commit().await?;
    Ok(Asking::Parked)
}

/// Where the open round of a parked task's questions stands, under the claim.
pub enum TaskAnswers {
    /// Every input is decided.
    Answered(Vec<(String, patina_tools::mcp::ElicitationAnswer)>),
    /// The claim holds, but there is no open round of questions.
    NoOpenRound,
    /// The claim expired, was taken over, or the run stopped waiting on this task.
    Stale,
}

/// Where the open round of a parked task's questions stands, under the claim. Once every
/// input is decided the answers are returned once and the round is closed in the same transaction.
///
/// # Errors
/// Returns an error when the database fails or an answer cannot be opened.
pub async fn answers(
    pool: &PgPool,
    claim: &TaskClaim,
    owner: &str,
) -> Result<TaskAnswers, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) =
        crate::ledger::Guard::lock(&mut tx, claim.application_id, claim.run_id).await?
    else {
        return Ok(TaskAnswers::Stale);
    };
    if guard.deadline(&mut tx).await?.is_none() {
        return Ok(TaskAnswers::Stale);
    }

    let row: Option<(i32, Option<Uuid>)> = query_as(
        "SELECT fence, wait_generation FROM run
         WHERE (application_id, id) = ($1, $2) AND status = 'waiting_mcp_task'
           AND cancel_requested_at IS NULL AND paused_budget IS NULL
         FOR NO KEY UPDATE",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((fence, generation)) = row else {
        return Ok(TaskAnswers::Stale);
    };
    let call: Option<Uuid> = query_scalar(
        "SELECT tool_call_id FROM run_mcp_task
         WHERE (application_id, run_id) = ($1, $2) AND phase = 'working'
           AND claim_owner = $3 AND claim_generation = $4
           AND claim_until > clock_timestamp()
         FOR NO KEY UPDATE",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(owner)
    .bind(claim.generation)
    .fetch_optional(&mut *tx)
    .await?;
    if call != Some(claim.tool_call_id) {
        return Ok(TaskAnswers::Stale);
    }
    let Some(generation) = generation else {
        return Ok(TaskAnswers::NoOpenRound);
    };
    let run = RunFence {
        application_id: claim.application_id,
        run_id: claim.run_id,
        fence,
    };
    let answers = rounds::elicitation_answers(&mut tx, run, generation).await?;
    let updated = query(
        "UPDATE run_mcp_task SET answer_update_pending = true
          WHERE (application_id, run_id) = ($1, $2)
            AND claim_owner = $3 AND claim_generation = $4 AND claim_until > clock_timestamp()",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(owner)
    .bind(claim.generation)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Ok(TaskAnswers::Stale);
    }
    query("UPDATE run SET wait_generation = NULL WHERE (application_id, id) = ($1, $2)")
        .bind(claim.application_id.0)
        .bind(claim.run_id.0)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(TaskAnswers::Answered(answers))
}

async fn lock_task_server(conn: &mut PgConnection, claim: &TaskClaim) -> Result<bool, StoreError> {
    Ok(query_scalar::<_, Uuid>(
        "SELECT id FROM mcp_server WHERE (application_id, id) = ($1, $2) FOR SHARE",
    )
    .bind(claim.application_id.0)
    .bind(claim.server_id)
    .fetch_optional(conn)
    .await?
    .is_some())
}
