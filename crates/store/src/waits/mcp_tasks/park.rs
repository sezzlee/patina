use std::time::Duration;

use chrono::{DateTime, Utc};
use patina_runtime::authority::Right;
use serde_json::json;
use sqlx::{PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::millis;
use crate::StoreError;
use crate::run::fence::RunFence;
use crate::run::run_steps::{AppendStep, StepKind, append_locked};
use crate::waits::checkpoint::{OUTCOME, TASK_ID, aad, checkpoint_aad, key};
use crate::waits::parking::{Parked, end_attempt, lock_for_park};
use crate::waits::wakeup::status_changed;

/// A tool call that became a task, and the turn to continue once it has a result.
pub struct Park<'a> {
    pub tool_call_id: Uuid,
    pub server_id: Uuid,
    pub server_url: &'a str,
    /// The approved write the call carries, whose result now comes only through the task.
    pub operation_id: Option<Uuid>,
    /// The connection grant the call ran on, `None` for a caller's bearer.
    pub grant_generation: Option<i32>,
    pub task_id: &'a str,
    pub expires_at: Option<DateTime<Utc>>,
    pub poll_after: Duration,
    pub checkpoint: &'a str,
}

/// Parks a running run on a task in one transaction: the saved turn, the task, the write's move
/// to `task_pending`, the end of the attempt and its permits, and `status.changed`.
///
/// # Errors
/// Returns an error when the database fails or the grant key is missing.
pub async fn park(pool: &PgPool, run: RunFence, park: Park<'_>) -> Result<Parked, StoreError> {
    park_call(
        pool,
        run,
        park.tool_call_id,
        park.checkpoint,
        Destination::Task(&park),
    )
    .await
}

pub enum Destination<'a> {
    Member(bool),
    Children {
        group_id: Uuid,
        mode: patina_tools::JoinMode,
    },
    Workflow {
        snapshot: Uuid,
        index: i32,
        digest: &'a str,
        input: &'a serde_json::Value,
    },
    Box(&'a serde_json::Value),
    Task(&'a Park<'a>),
    Input(&'a patina_tools::InputWait),
}
pub async fn park_call(
    pool: &PgPool,
    run: RunFence,
    call: Uuid,
    checkpoint: &str,
    destination: Destination<'_>,
) -> Result<Parked, StoreError> {
    park_call_with_history(pool, run, call, checkpoint, destination, None).await
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep the fenced checkpoint transaction and its rollback paths together"
)]
pub async fn park_call_with_history(
    pool: &PgPool,
    run: RunFence,
    call: Uuid,
    checkpoint: &str,
    destination: Destination<'_>,
    partial: Option<&crate::session::session_history::PartialTurn>,
) -> Result<Parked, StoreError> {
    use patina_tools::InputWait;
    let app = run.application_id;
    let mut tx = pool.begin().await?;
    let workflow = matches!(destination, Destination::Workflow { .. });
    let member = matches!(destination, Destination::Member(_));
    let children = matches!(destination, Destination::Children { .. });
    if matches!(
        destination,
        Destination::Input(InputWait::Write { server: None, .. })
    ) {
        crate::gateway::lock_registration(&mut tx, app).await?;
    }
    if workflow || member {
        crate::session::sessions::lock_application_for_admission(
            &mut tx,
            app,
            crate::session::sessions::AdmissionLock::Exclusive,
        )
        .await?;
    }
    let (server, operation, authorizing) = match &destination {
        Destination::Task(task) => (Some(task.server_id), task.operation_id, false),
        Destination::Workflow { .. }
        | Destination::Children { .. }
        | Destination::Member(_)
        | Destination::Box(_)
        | Destination::Input(InputWait::Questions(_)) => (None, None, false),
        Destination::Input(InputWait::Write { server, .. }) => {
            (server.map(|pair| pair.0), None, true)
        }
        Destination::Input(InputWait::Elicitation {
            server, operation, ..
        }) => (Some(*server), *operation, false),
    };
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(Parked::FenceLost);
    };
    let a = guard.authority();
    let allowed = match &destination {
        Destination::Workflow { .. } | Destination::Children { .. } => true,
        Destination::Member(_) => {
            guard.is_root()
                && guard.permits_tool(patina_tools::team::NAME, false)
                && a.permissions
                    .rights
                    .contains(&Right::Coordinate("assign".into()))
        }
        Destination::Input(InputWait::Questions(_)) => a.permissions.rights.contains(&Right::Ask),
        Destination::Input(InputWait::Write { .. }) => {
            a.permissions.rights.contains(&Right::ForwardApproval)
        }
        Destination::Box(request) => {
            let name = request["name"].as_str().unwrap_or_default();
            a.permissions.rights.contains(&Right::Sandbox)
                && (guard.permits_tool(name, false) || guard.permits_tool(name, true))
        }
        Destination::Task(_) | Destination::Input(InputWait::Elicitation { .. }) => server
            .is_some_and(|id| {
                let id = id.to_string();
                a.permissions
                    .rights
                    .iter()
                    .any(|right| matches!(right, Right::External{server,..} if *server==id))
            }),
    };
    if !allowed {
        return Ok(Parked::Refused);
    }
    if matches!(destination, Destination::Input(InputWait::Questions(_))) {
        guard.lock_split_runs(&mut tx).await?;
    }
    let check = lock_for_park(
        &mut tx,
        run,
        server,
        operation,
        call,
        authorizing,
        matches!(destination, Destination::Input(_)),
    )
    .await?;
    if check != Parked::Parked {
        return Ok(check);
    }
    if let Destination::Children { group_id, mode } = destination {
        if !guard.permits(&mut tx, run).await? {
            return Ok(Parked::FenceLost);
        }
        let parked = crate::ledger::splits::park(&mut tx, run, call, group_id, mode).await?;
        if parked != Parked::Parked {
            return Ok(parked);
        }
    }
    let key = key()?;
    let binding = matches!(destination, Destination::Box(_)).then(|| (Uuid::new_v4(), run.fence));
    let checkpoint = key.seal(checkpoint, checkpoint_aad(run, call, binding).as_bytes())?;

    let (durable, pending): (bool,bool) = query_as(
        "SELECT durable_fence IS NOT NULL, step_mutation_pending FROM run WHERE (application_id, id, fence) = ($1, $2, $3)",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_one(&mut *tx)
    .await?;
    if binding.is_some() && pending {
        return Ok(Parked::Refused);
    }
    let ledger_saved = if durable {
        match append_locked(
            &mut tx,
            run,
            StepKind::Park,
            &json!({ "state": checkpoint }),
        )
        .await?
        {
            AppendStep::Committed => true,
            AppendStep::PayloadTooLarge => {
                // Establish a replay boundary even though the encrypted state needs the fallback.
                append_locked(&mut tx, run, StepKind::Park, &serde_json::Value::Null).await?;
                false
            }
            AppendStep::CancelRequested => return Ok(Parked::CancelRequested),
            AppendStep::FenceLost => return Ok(Parked::FenceLost),
        }
    } else {
        false
    };
    if !ledger_saved {
        // The temporary encrypted checkpoint also allows an oversized run to wake normally.
        query(
            "INSERT INTO run_agent_checkpoint (application_id, run_id, fence, sealed_state)
             VALUES ($1, $2, $3, $4) ON CONFLICT (application_id, run_id) DO UPDATE
             SET fence = EXCLUDED.fence, sealed_state = EXCLUDED.sealed_state,
                 updated_at = clock_timestamp()",
        )
        .bind(app.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(&checkpoint)
        .execute(&mut *tx)
        .await?;
    }
    if let Destination::Member(any) = destination
        && !crate::coordination::teams::park(&mut tx, run, call, any).await?
    {
        return Ok(Parked::Refused);
    }
    if let Destination::Workflow {
        snapshot,
        index,
        digest,
        input,
    } = destination
    {
        use crate::coordination::workflows::calls::Start;
        let decision = Box::pin(crate::coordination::workflows::calls::start(
            &mut tx, run, call, snapshot, index, digest, input,
        ))
        .await?;
        if let Start::Refused(reason) = decision {
            tx.rollback().await?;
            return Ok(Parked::WorkflowRefused(reason));
        }
    }
    if let Destination::Input(wait) = destination
        && !crate::waits::run_inputs::continuation::prepare(&mut tx, run, call, wait).await?
    {
        return Ok(Parked::Refused);
    }
    if let (Destination::Box(request), Some((generation, _))) = (&destination, binding) {
        let requested: Option<i32> = query_scalar(
            "UPDATE run r SET box_wait_tool_call_id=$4, box_wait_fence=r.fence, wait_generation=$5,
                 box_demanded_at=clock_timestamp(), last_event_seq=last_event_seq+1
             FROM session s JOIN profile_revision p ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
             WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)
               AND (s.application_id,s.id)=(r.application_id,r.session_id)
               AND p.settings->>'sandboxMode'='on_demand' AND r.tool_overrides->>'native' IS DISTINCT FROM 'none'
               AND r.box_demanded_at IS NULL AND r.box_attached_fence IS NULL
               AND (r.execution_deadline_at > clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL))
               AND (r.workflow_id IS NULL OR EXISTS (SELECT FROM workflow w
                    WHERE (w.application_id,w.id)=(r.application_id,r.workflow_id)
                    AND w.rust_owned AND w.status='running' AND w.cancel_requested_at IS NULL AND NOT workflow_cancel_pending(w.application_id,w.id)
                    AND workflow_deadline(w.deadline_at,w.paused_budget)>clock_timestamp()))
             RETURNING r.last_event_seq")
            .bind(app.0).bind(run.run_id.0).bind(run.fence).bind(call).bind(generation)
            .fetch_optional(&mut *tx).await?;
        let Some(seq) = requested else {
            return Ok(Parked::Refused);
        };
        query(
            "INSERT INTO run_event (application_id,run_id,seq,type,payload)
               VALUES ($1,$2,$3,'tool.requested',$4)",
        )
        .bind(app.0)
        .bind(run.run_id.0)
        .bind(seq)
        .bind(*request)
        .execute(&mut *tx)
        .await?;
        query("INSERT INTO outbox (run_id,topic,eligible_at) VALUES ($1,'run.dispatch',clock_timestamp())")
            .bind(run.run_id.0).execute(&mut *tx).await?;
    }
    let seq: i32 = query_scalar(
        "UPDATE run SET status = 'waiting_mcp_task', lease_owner = NULL, lease_expires_at = NULL,
                gateway_write_in_flight = NULL, box_mutation_in_flight = NULL,
                last_event_seq = last_event_seq + 1, updated_at = clock_timestamp()
         WHERE (application_id, id, fence) = ($1, $2, $3)
         RETURNING last_event_seq",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_one(&mut *tx)
    .await?;
    if let Some(operation) = operation {
        let moved = query(
            "UPDATE gateway_operation SET state = 'task_pending'
             WHERE (application_id, run_id, fence, id, tool_call_id) = ($1, $2, $3, $4, $5)
               AND state = 'sent'",
        )
        .bind(app.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(operation)
        .bind(call)
        .execute(&mut *tx)
        .await?;
        if moved.rows_affected() == 0 {
            return Ok(Parked::Refused);
        }
    }
    if let Destination::Task(park) = destination {
        let task_id = key.seal(park.task_id, aad(app, run.run_id, TASK_ID).as_bytes())?;
        query(
        "INSERT INTO run_mcp_task (application_id, run_id, tool_call_id, server_id, operation_id,
                                   phase, sealed_task_id, expires_at, next_poll_at, server_url,
                                   grant_generation)
         VALUES ($1, $2, $3, $4, $5, 'working', $6, $7, clock_timestamp() + $8 * interval '1 ms', $9,
                 $10)
         ON CONFLICT (application_id, run_id) DO UPDATE
           SET tool_call_id = EXCLUDED.tool_call_id, server_id = EXCLUDED.server_id,
               server_url = EXCLUDED.server_url, grant_generation = EXCLUDED.grant_generation,
               operation_id = EXCLUDED.operation_id, phase = 'working',
               sealed_task_id = EXCLUDED.sealed_task_id, sealed_outcome = NULL,
               expires_at = EXCLUDED.expires_at, next_poll_at = EXCLUDED.next_poll_at,
               poll_failures = 0, claim_owner = NULL, claim_until = NULL,
               answer_update_pending = false, last_progress_at = NULL,
               created_at = clock_timestamp()",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(park.tool_call_id)
    .bind(park.server_id)
    .bind(park.operation_id)
    .bind(&task_id)
    .bind(park.expires_at)
    .bind(millis(park.poll_after))
    .bind(park.server_url)
    .bind(park.grant_generation)
    .execute(&mut *tx)
    .await?;
    }
    end_attempt(&mut tx, run).await?;
    if binding.is_some() || workflow || member || children {
        query(
            "INSERT INTO run_event (application_id,run_id,seq,type,payload)
               VALUES ($1,$2,$3,'status.changed',$4)",
        )
        .bind(app.0)
        .bind(run.run_id.0)
        .bind(seq)
        .bind(json!({"status":"waiting","waitReason":if member{"member"}else if workflow{"workflow"}else if children{"children"}else{"box"}}))
        .execute(&mut *tx)
        .await?;
    } else {
        status_changed(&mut tx, app, run.run_id, seq, "waiting").await?;
    }
    if workflow || member || children {
        use crate::ledger::{Outcome, Transition, Wait};
        let generation=query_scalar("UPDATE run SET execution_deadline_at=NULL WHERE (application_id,id)=($1,$2) RETURNING wait_generation")
                .bind(app.0).bind(run.run_id.0).fetch_one(&mut *tx).await?;
        if guard
            .apply(
                &mut tx,
                Transition::Park {
                    fence: i64::from(run.fence),
                    generation,
                    wait: Wait::Children,
                },
            )
            .await?
            != Outcome::Applied(())
        {
            return Ok(Parked::DeadlineExceeded);
        }
    } else if !guard
        .sync_wait(&mut tx, run.run_id, Some(run.fence))
        .await?
    {
        return Ok(Parked::DeadlineExceeded);
    }
    if let Some(partial) = partial {
        partial.stage(&mut tx, run).await?;
    }
    tx.commit().await?;
    Ok(Parked::Parked)
}

/// The agent has already yielded its turn for workspace export. After a
/// refused admission, immediately queue that saved turn with a rejection.
/// No child, wait generation, waiting status is created.
pub async fn reject_workflow(
    pool: &PgPool,
    run: RunFence,
    call: Uuid,
    checkpoint: &str,
    reason: crate::coordination::workflows::CallRefusal,
    partial: Option<&crate::session::session_history::PartialTurn>,
) -> Result<Parked, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(Parked::FenceLost);
    };
    if !guard
        .sync_wait(&mut tx, run.run_id, Some(run.fence))
        .await?
    {
        return Ok(Parked::Refused);
    }
    let check = lock_for_park(&mut tx, run, None, None, call, false, false).await?;
    if check != Parked::Parked {
        return Ok(check);
    }
    let app = run.application_id;
    let key = key()?;
    let state = key.seal(checkpoint, checkpoint_aad(run, call, None).as_bytes())?;
    let result = match reason {
        crate::coordination::workflows::CallRefusal::PlanLimitExceeded(details) => json!({
            "code":patina_contracts::v1::ErrorCode::PlanLimitExceeded,
            "details":details
        })
        .to_string(),
        other => other.to_string(),
    };
    let rejection = key.seal(&result, aad(app, run.run_id, OUTCOME).as_bytes())?;
    // Mark the replay boundary even when the sealed state exceeds the ledger limit.
    match append_locked(&mut tx, run, StepKind::Park, &serde_json::Value::Null).await? {
        AppendStep::Committed => (),
        AppendStep::CancelRequested => return Ok(Parked::CancelRequested),
        AppendStep::FenceLost => return Ok(Parked::FenceLost),
        AppendStep::PayloadTooLarge => return Err(StoreError::InvalidPolicy),
    }
    query("INSERT INTO run_agent_checkpoint(application_id,run_id,fence,sealed_state,rejected_call_id,sealed_rejection)
           VALUES ($1,$2,$3,$4,$5,$6)")
        .bind(app.0).bind(run.run_id.0).bind(run.fence).bind(state).bind(call).bind(rejection).execute(&mut *tx).await?;
    let seq=query_scalar(
        "WITH released AS (UPDATE run SET status='queued',lease_owner=NULL,lease_expires_at=NULL,
            last_event_seq=last_event_seq+1,updated_at=clock_timestamp()
            WHERE (application_id,id,fence)=($1,$2,$3) RETURNING last_event_seq),
         ended AS (UPDATE attempt a SET ended_at=clock_timestamp() FROM run r WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND a.run_id=r.id AND a.fence=r.fence),
         freed AS (DELETE FROM provider_run_permit WHERE application_id=$1 AND run_id=$2),
         scheduled AS (INSERT INTO outbox(run_id,topic,eligible_at) VALUES ($2,'run.dispatch',clock_timestamp()))
         SELECT last_event_seq FROM released")
        .bind(app.0).bind(run.run_id.0).bind(run.fence).fetch_one(&mut *tx).await?;
    status_changed(&mut tx, app, run.run_id, seq, "queued").await?;
    if let Some(partial) = partial {
        partial.stage(&mut tx, run).await?;
    }
    tx.commit().await?;
    Ok(Parked::Parked)
}
