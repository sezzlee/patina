//! A final answer waits under its original fence. There is no tool to
//! resume, so only the coordination driver can consume this checkpoint.
use patina_contracts::{
    ApplicationId, RunId, SessionId,
    v1::{ContextTrimmed, RunResult},
};
use sqlx::{PgConnection, PgPool, query, query_as};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::finish::{FinishState, Finished, commit_answer, write_run_outcome};
use crate::{
    StoreError,
    gateway::GrantKey,
    ledger::{Guard, Outcome, Transition, Wait},
    run::fence::{RunFence, lock_run_fence},
    session::session_history::HistoryTurn,
    waits::mcp_tasks,
};

// Only ordinary terminal outcomes release a successful answer. An uncertain
// child stops its owners through Guard::split_attention in its own transaction.
macro_rules! outstanding {
    () => {
        "EXISTS (SELECT FROM execution_split g JOIN execution_split_child x
            ON (x.application_id,x.root_id,x.group_id)=(g.application_id,g.root_id,g.id)
          JOIN run child ON (child.application_id,child.execution_root_id,child.id)=
                            (x.application_id,x.root_id,x.child_node_id)
          WHERE (g.application_id,g.root_id,g.parent_run_id)=(r.application_id,r.execution_root_id,r.id)
            AND child.status NOT IN ('succeeded','failed','cancelled'))"
    };
}

fn key() -> Result<GrantKey, StoreError> {
    GrantKey::configured()?.ok_or(StoreError::GatewaySecret)
}

fn aad(run: RunFence, generation: Uuid) -> String {
    format!(
        "patina/split-answer/v1\n{}\n{}\n{}\n{generation}",
        run.application_id.0, run.run_id.0, run.fence
    )
}

pub(super) async fn check(
    conn: &mut PgConnection,
    run: RunFence,
    session: Option<SessionId>,
) -> Result<Option<(bool, bool)>, StoreError> {
    Ok(query_as(concat!(
        "SELECT ",
        unresolved_write!(),
        ", ",
        outstanding!(),
        " FROM run r WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)
           AND r.status='running' AND r.lease_expires_at>clock_timestamp()
           AND ($4::uuid IS NULL OR r.session_id=$4)"
    ))
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(session.map(|s| s.0))
    .fetch_optional(conn)
    .await?)
}

pub(super) async fn park(
    conn: &mut PgConnection,
    guard: &Guard,
    run: RunFence,
    result: &RunResult,
    turn: Option<&HistoryTurn>,
    trimmed: ContextTrimmed,
) -> Result<FinishState, StoreError> {
    let generation = Uuid::now_v7();
    let answer = Zeroizing::new(serde_json::to_string(&(result, turn, trimmed))?);
    let sealed = key()?.seal(&answer, aad(run, generation).as_bytes())?;
    // The answer is final even while already admitted children drain.
    guard.close_answer_plan(conn).await?;
    let parked = query(
        "WITH parked AS (
            UPDATE run SET status='waiting_mcp_task',wait_generation=$4,execution_deadline_at=NULL,
                lease_owner=NULL,lease_expires_at=NULL,messages_closed_at=coalesce(messages_closed_at,clock_timestamp()),
                last_event_seq=last_event_seq+1,updated_at=clock_timestamp()
            WHERE (application_id,id,fence)=($1,$2,$3) AND status='running'
              AND lease_expires_at>clock_timestamp() AND cancel_requested_at IS NULL AND wait_generation IS NULL
            RETURNING application_id,id,fence,last_event_seq
         ), saved AS (
            INSERT INTO run_agent_checkpoint(application_id,run_id,fence,split_answer_generation,sealed_state)
            SELECT application_id,id,fence,$4,$5 FROM parked
         )
         INSERT INTO run_event(application_id,run_id,seq,type,payload)
         SELECT application_id,id,last_event_seq,'status.changed','{\"status\":\"waiting\",\"waitReason\":\"children\"}'::jsonb FROM parked"
    )
    .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(generation).bind(sealed)
    .execute(&mut *conn).await?;
    let wait = Transition::Park {
        fence: i64::from(run.fence),
        generation,
        wait: Wait::Children,
    };
    if parked.rows_affected() == 0 || guard.apply(conn, wait).await? != Outcome::Applied(()) {
        return Ok(FinishState::FenceLost);
    }
    mcp_tasks::end_attempt(conn, run).await?;
    Ok(FinishState::Finished)
}

pub(crate) async fn complete_ready(
    pool: &PgPool,
    application: Option<ApplicationId>,
    batch: u32,
) -> Result<(), StoreError> {
    let ready = query_as::<_, (Uuid, Uuid, i32, Uuid)>(concat!(
        "SELECT c.application_id,c.run_id,c.fence,c.split_answer_generation
         FROM run_agent_checkpoint c JOIN run r ON (r.application_id,r.id,r.fence,r.wait_generation)=
              (c.application_id,c.run_id,c.fence,c.split_answer_generation)
         JOIN execution_root e ON (e.application_id,e.id)=(r.application_id,r.execution_root_id)
         JOIN execution_node n ON (n.application_id,n.root_id,n.id,n.wait_generation)=
             (r.application_id,r.execution_root_id,r.execution_node_id,r.wait_generation)
         WHERE ($1::uuid IS NULL OR c.application_id=$1) AND c.split_answer_generation IS NOT NULL
           AND r.status='waiting_mcp_task' AND r.cancel_requested_at IS NULL AND e.state='open'
           AND n.wait_kind='children' AND n.cancel_requested_at IS NULL
           AND NOT ", outstanding!(), " ORDER BY c.updated_at,c.run_id LIMIT $2"
    ))
    .bind(application.map(|a|a.0)).bind(i64::from(batch)).fetch_all(pool).await?;
    for (app, id, fence, generation) in ready {
        let run = RunFence {
            application_id: ApplicationId(app),
            run_id: RunId(id),
            fence,
        };
        complete(pool, run, generation).await?;
    }
    Ok(())
}

async fn complete(pool: &PgPool, run: RunFence, generation: Uuid) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = Guard::for_fence(&mut tx, run).await? else {
        return Ok(());
    };
    guard.lock_split_runs(&mut tx).await?;
    lock_run_fence(&mut tx, run).await?;
    // Recheck after the root and run locks. A racing completion or cancellation
    // deletes the checkpoint through run_clear_parked_turn.
    let Some((sealed, pending_write)) = query_as::<_, (String, bool)>(concat!(
        "SELECT c.sealed_state,", unresolved_write!(), "
         FROM run r JOIN run_agent_checkpoint c ON (c.application_id,c.run_id,c.fence,c.split_answer_generation)=
             (r.application_id,r.id,r.fence,r.wait_generation)
         JOIN execution_node n ON (n.application_id,n.root_id,n.id,n.wait_generation)=
             (r.application_id,r.execution_root_id,r.execution_node_id,r.wait_generation)
         WHERE (r.application_id,r.id,r.fence,r.wait_generation)=($1,$2,$3,$4)
           AND r.status='waiting_mcp_task' AND r.cancel_requested_at IS NULL
           AND n.wait_kind='children' AND n.cancel_requested_at IS NULL AND NOT ", outstanding!(),
        " FOR NO KEY UPDATE OF c"
    ))
    .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(generation)
    .fetch_optional(&mut *tx).await? else {
        return Ok(());
    };
    if guard.deadline(&mut tx).await?.is_none() {
        guard.cancel(&mut tx).await?;
        tx.commit().await?;
        return Ok(());
    }
    let answer = key()?.open(&sealed, aad(run, generation).as_bytes())?;
    let (result, turn, trimmed): (RunResult, Option<HistoryTurn>, ContextTrimmed) =
        serde_json::from_str(&answer)?;
    let outcome = match turn {
        Some(turn) => Finished::SucceededWithHistory(result, turn),
        None => Finished::Succeeded(result),
    };
    let outcome = commit_answer(&mut tx, run, outcome, pending_write).await?;
    let success = matches!(outcome, Finished::Succeeded(_));
    if write_run_outcome(&mut tx, run, outcome, trimmed, Some(generation)).await?
        == FinishState::Finished
        && guard.finish_answer(&mut tx, generation, success).await?
    {
        if success {
            query("DELETE FROM run_partial_turn WHERE (application_id,run_id,fence)=($1,$2,$3)")
                .bind(run.application_id.0)
                .bind(run.run_id.0)
                .bind(run.fence)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
    }
    Ok(())
}
