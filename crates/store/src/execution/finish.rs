use patina_contracts::{
    admin::ProviderFailureDetail,
    v1::{ContextTrimmed, FailureCode, RunFailure, RunResult},
};
use serde_json::json;
use sqlx::{PgConnection, PgPool, query, query_scalar};
use uuid::Uuid;

use super::split_answers;
use crate::{
    StoreError,
    ledger::Guard,
    run::fence::{RunFence, lock_run_fence},
    session::session_history::{
        Ending, HistoryTurn, PartialTurn, append_turn, committed_turn_matches,
    },
};

pub enum Finished {
    Succeeded(RunResult),
    SucceededWithHistory(RunResult, HistoryTurn),
    Failed(RunFailure),
    FailedWithProviderDetail(RunFailure, Box<ProviderFailureDetail>),
    RequestRejected(RunFailure, Box<ProviderFailureDetail>),
    Cancelled,
    NeedsAttention,
}

#[derive(Debug, PartialEq, Eq)]
pub enum FinishState {
    Finished,
    FenceLost,
    HistoryMismatch,
}

pub async fn finish_run(
    pool: &PgPool,
    run: RunFence,
    outcome: Finished,
) -> Result<FinishState, StoreError> {
    finish_run_with_context(pool, run, outcome, ContextTrimmed::default()).await
}

pub async fn finish_run_with_context(
    pool: &PgPool,
    run: RunFence,
    outcome: Finished,
    context_trimmed: ContextTrimmed,
) -> Result<FinishState, StoreError> {
    finish_run_with_history(pool, run, outcome, context_trimmed, None).await
}

pub async fn finish_run_with_history(
    pool: &PgPool,
    run: RunFence,
    outcome: Finished,
    context_trimmed: ContextTrimmed,
    mut partial: Option<PartialTurn>,
) -> Result<FinishState, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = Guard::for_fence(&mut tx, run).await? else {
        // Run retention can remove the fence before a successful commit is acknowledged.
        return if let Finished::SucceededWithHistory(_, turn) = &outcome {
            confirm_turn(&mut tx, run, turn).await
        } else {
            Ok(FinishState::FenceLost)
        };
    };
    guard.lock_split_runs(&mut tx).await?;
    lock_run_fence(&mut tx, run).await?;
    // A duration threshold may first be crossed at commit. Decide before
    // writing any history, while the same fence still owns the run.
    let stopped = crate::run::run_anomalies::evaluate(&mut tx, run, None, true).await?;
    let outcome = if !matches!(
        outcome,
        Finished::NeedsAttention | Finished::Succeeded(_) | Finished::SucceededWithHistory(..)
    ) && let Some(failure) = guard.exhaustion(&mut tx).await?
    {
        Finished::Failed(failure)
    } else if matches!(outcome, Finished::Cancelled) && lost_sign_in(&mut tx, run).await? {
        Finished::Failed(RunFailure {
            code: FailureCode::ProviderAuthExpired,
            message: "The configured subscription is unavailable.".into(),
            reason: None,
        })
    } else {
        outcome
    };
    let mut outcome = match outcome {
        Finished::Succeeded(_) | Finished::SucceededWithHistory(..) if stopped => {
            if let Finished::SucceededWithHistory(_, turn) = outcome {
                partial = Some(PartialTurn::from_answer(turn));
            }
            Finished::Failed(RunFailure {
                code: FailureCode::AnomalyDetected,
                message: "The run reached a configured anomaly threshold.".into(),
                reason: None,
            })
        }
        outcome => outcome,
    };
    let answer = match &outcome {
        Finished::SucceededWithHistory(result, turn) => Some((result, Some(turn))),
        Finished::Succeeded(result) => Some((result, None)),
        _ => None,
    };
    if let Some((result, turn)) = answer {
        let Some((pending_write, waiting)) =
            split_answers::check(&mut tx, run, turn.map(|t| t.session_id)).await?
        else {
            let Some(turn) = turn else {
                return Ok(FinishState::FenceLost);
            };
            return confirm_turn(&mut tx, run, turn).await;
        };
        if !pending_write && waiting {
            let state =
                split_answers::park(&mut tx, &guard, run, result, turn, context_trimmed).await?;
            if state == FinishState::Finished {
                if let Finished::SucceededWithHistory(_, turn) = outcome {
                    PartialTurn::from_answer(turn).stage(&mut tx, run).await?;
                }
                tx.commit().await?;
            }
            return Ok(state);
        }
        if pending_write && let Finished::SucceededWithHistory(_, turn) = outcome {
            partial = Some(PartialTurn::from_answer(turn));
            outcome = Finished::NeedsAttention;
        } else {
            outcome = commit_answer(&mut tx, run, outcome, pending_write).await?;
        }
    }
    let success = matches!(
        outcome,
        Finished::Succeeded(_) | Finished::SucceededWithHistory(..)
    );
    let rejected = matches!(outcome, Finished::RequestRejected(..));
    let state = write_run_outcome(&mut tx, run, outcome, context_trimmed, None).await?;
    if !success && let Some(partial) = partial {
        let saved = save_interruption(&mut tx, run, partial, &state, rejected).await?;
        if saved != FinishState::Finished || state == FinishState::FenceLost {
            return Ok(saved);
        }
    }
    if state == FinishState::Finished {
        if !guard.finish(&mut tx, run, success).await? {
            return Ok(FinishState::FenceLost);
        }
        tx.commit().await?;
    }
    Ok(state)
}

/// An expired sign-in ends the run's authority, which stops the worker the same way a
/// cancellation does.
async fn lost_sign_in(conn: &mut PgConnection, run: RunFence) -> Result<bool, StoreError> {
    Ok(query_scalar(
        "SELECT EXISTS (
             SELECT FROM run r JOIN attempt a ON (a.run_id, a.fence) = (r.id, r.fence)
             JOIN subscription_account s ON s.id = a.subscription_account_id
             WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3)
               AND r.cancel_requested_at IS NULL AND s.status = 'expired' AND s.revoked_at IS NULL)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_one(conn)
    .await?)
}

async fn confirm_turn(
    conn: &mut PgConnection,
    run: RunFence,
    turn: &HistoryTurn,
) -> Result<FinishState, StoreError> {
    Ok(match committed_turn_matches(conn, run, turn).await? {
        Some(true) => FinishState::Finished,
        Some(false) => FinishState::HistoryMismatch,
        None => FinishState::FenceLost,
    })
}

// Read back the status chosen by write_run_outcome under the same row lock.
// A retry can only confirm a previously committed turn, never append one.
async fn save_interruption(
    conn: &mut PgConnection,
    run: RunFence,
    partial: PartialTurn,
    state: &FinishState,
    rejected: bool,
) -> Result<FinishState, StoreError> {
    let status: Option<String> = query_scalar(
        "SELECT status::text FROM run WHERE (application_id,id,fence,session_id)=($1,$2,$3,$4)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(partial.turn.session_id.0)
    .fetch_optional(&mut *conn)
    .await?;
    let ending = match status.as_deref() {
        Some("needs_attention") if *state == FinishState::Finished => {
            partial.stage(conn, run).await?;
            return Ok(FinishState::Finished);
        }
        Some("cancelled") => Ending::Cancelled,
        Some("failed") if rejected => Ending::RequestRejected,
        Some("failed") => Ending::Failed,
        _ => return Ok(FinishState::FenceLost),
    };
    let turn = partial.finish(ending)?;
    if *state == FinishState::FenceLost {
        return confirm_turn(conn, run, &turn).await;
    }
    Ok(if append_turn(conn, run, &turn).await? {
        FinishState::Finished
    } else {
        FinishState::HistoryMismatch
    })
}

pub(super) async fn commit_answer(
    conn: &mut PgConnection,
    run: RunFence,
    outcome: Finished,
    pending_write: bool,
) -> Result<Finished, StoreError> {
    if pending_write {
        return Ok(Finished::NeedsAttention);
    }
    let Finished::SucceededWithHistory(result, turn) = outcome else {
        return Ok(outcome);
    };
    if !append_turn(conn, run, &turn).await? {
        return Ok(Finished::Failed(RunFailure {
            code: FailureCode::Internal,
            message: "The session history changed during the run.".into(),
            reason: None,
        }));
    }
    Ok(Finished::Succeeded(result))
}

pub(super) async fn write_run_outcome(
    conn: &mut PgConnection,
    run: RunFence,
    outcome: Finished,
    context_trimmed: ContextTrimmed,
    generation: Option<Uuid>,
) -> Result<FinishState, StoreError> {
    let (status, result, failure, provider_detail) = match outcome {
        Finished::Succeeded(result) | Finished::SucceededWithHistory(result, _) => {
            ("succeeded", Some(json!(result)), None, None)
        }
        Finished::Failed(failure) => ("failed", None, Some(json!(failure)), None),
        Finished::FailedWithProviderDetail(failure, detail)
        | Finished::RequestRejected(failure, detail) => (
            "failed",
            None,
            Some(json!(failure)),
            Some(sqlx::types::Json(detail)),
        ),
        Finished::Cancelled => ("cancelled", None, None, None),
        Finished::NeedsAttention => ("needs_attention", None, None, None),
    };
    let written = query(concat!(
         "WITH terminal AS (
             SELECT r.application_id, r.id, ", pending_tool_call!(), " AS pending_tool,
                    CASE WHEN ", unresolved_write!(), " OR $4 = 'needs_attention' THEN 'needs_attention'
                         WHEN r.cancel_requested_at IS NOT NULL AND $4 <> 'succeeded' AND coalesce($6::jsonb->>'code','')<>'resource_exhausted' THEN 'cancelled'
                         ELSE $4 END AS status
             FROM run r WHERE r.application_id = $1 AND r.id = $2 AND r.fence = $3
               AND (($9::uuid IS NULL AND r.status = 'running' AND r.lease_expires_at > clock_timestamp())
                 OR (r.status='waiting_mcp_task' AND r.wait_generation=$9 AND r.cancel_requested_at IS NULL))
         ), finished AS (
             UPDATE run r SET status = terminal.status::run_status,
                 wait_generation = CASE WHEN $9 IS NULL THEN r.wait_generation END,
                 result = CASE WHEN terminal.status = 'succeeded' THEN $5::jsonb END,
                 failure_code = CASE WHEN terminal.status = 'failed' THEN $6::jsonb->>'code' END,
                 failure_message = CASE WHEN terminal.status = 'failed' THEN $6::jsonb->>'message' END,
                 failure_reason = CASE WHEN terminal.status = 'failed' THEN $6::jsonb->>'reason' END,
                 provider_detail = CASE WHEN terminal.status = 'failed' THEN $8::jsonb END,
                 attention = CASE WHEN terminal.status = 'needs_attention' THEN 'recovery_unsupported' END,
                 attention_at = CASE WHEN terminal.status = 'needs_attention' THEN clock_timestamp() END,
                 finished_at = CASE WHEN terminal.status <> 'needs_attention' THEN clock_timestamp() END,
                 lease_owner = NULL, lease_expires_at = NULL, gateway_write_in_flight = NULL,
                 box_mutation_in_flight = NULL,
                 last_event_seq = last_event_seq + 1 + (terminal.pending_tool IS NOT NULL)::int,
                 updated_at = clock_timestamp()
             FROM terminal WHERE (r.application_id, r.id) = (terminal.application_id, terminal.id)
               AND ($9 IS NOT NULL OR r.lease_expires_at > clock_timestamp())
             RETURNING r.application_id, r.id, r.fence, r.last_event_seq, r.status, r.workflow_id,
                       terminal.pending_tool, r.result, r.failure_message, r.finished_at
         ), measured AS (
             UPDATE run_metrics m SET succeeded_at=f.finished_at FROM finished f
             WHERE (m.application_id,m.run_id)=(f.application_id,f.id) AND f.status='succeeded'
               AND f.workflow_id IS NULL AND NOT EXISTS (
                   SELECT FROM team_turn WHERE (application_id,run_id)=(f.application_id,f.id))
         ), ended AS (
             UPDATE attempt a SET ended_at = clock_timestamp() FROM finished f
             WHERE a.run_id = f.id AND a.fence = f.fence AND a.ended_at IS NULL
         ), released AS (
             DELETE FROM provider_run_permit p USING finished f
             WHERE (p.application_id, p.run_id, p.fence) = (f.application_id, f.id, f.fence)
         ), unresolved AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                    jsonb_build_object('toolCallId', pending_tool, 'outcome', 'uncertain')
             FROM finished WHERE pending_tool IS NOT NULL
         )
         INSERT INTO run_event (application_id, run_id, seq, type, payload) SELECT application_id, id, last_event_seq,
             CASE status WHEN 'needs_attention' THEN 'status.changed' ELSE 'run.' || status::text END,
             CASE status WHEN 'succeeded' THEN jsonb_build_object('result', result)
                         WHEN 'failed' THEN jsonb_build_object('failure', $6::jsonb)
                         WHEN 'needs_attention' THEN '{\"status\":\"needs_attention\"}'::jsonb ELSE '{}'::jsonb END
             || COALESCE($7::jsonb, '{}'::jsonb)
         FROM finished",
    ))
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(status)
    .bind(result)
    .bind(failure)
    .bind((!context_trimmed.is_empty()).then(|| json!({ "contextTrimmed": context_trimmed })))
    .bind(provider_detail)
    .bind(generation)
    .execute(conn)
    .await?;
    Ok(if written.rows_affected() == 0 {
        FinishState::FenceLost
    } else {
        FinishState::Finished
    })
}
