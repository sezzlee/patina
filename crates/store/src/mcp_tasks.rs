//! Runs parked on an external MCP server's task.
//!
//! A run whose tool call became a task saves its turn and the task id, and leaves `running`:
//! its worker slot, provider permits and sandbox go back, while its session, gateway token and
//! place in the application's quotas stay. A worker's task supervisor polls the task under a
//! claim and queues the run again once the task has something for it; the resumed run takes the
//! saved turn and what the task produced, and carries on. Both are sealed to their run, and the
//! run forgets them when it ends.

use std::time::Duration;

use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, RunId};
use serde_json::json;
use sqlx::{FromRow, PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
    gateway::GrantKey,
    run_steps::{AppendStep, StepKind, append_locked},
};

const CHECKPOINT: &str = "checkpoint";
const TASK_ID: &str = "task-id";
const OUTCOME: &str = "task-outcome";

fn aad(app: ApplicationId, run: RunId, part: &str) -> String {
    format!("patina/mcp/{part}/v1\n{}\n{}", app.0, run.0)
}

fn key() -> Result<GrantKey, StoreError> {
    GrantKey::configured()?.ok_or(StoreError::GatewaySecret)
}

const MAX_INTERVAL_MS: i64 = 365 * 24 * 60 * 60 * 1000;

pub(crate) fn seal_workflow_outcome(
    app: ApplicationId,
    run: RunId,
    text: &str,
) -> Result<String, StoreError> {
    key()?.seal(text, aad(app, run, OUTCOME).as_bytes())
}
fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis())
        .unwrap_or(MAX_INTERVAL_MS)
        .min(MAX_INTERVAL_MS)
}

macro_rules! end_parked_runs_sql {
    ($due:literal, $code:literal, $message:literal $(, $cleanup:literal)?) => {
        concat!(
            "WITH due AS (",
            $due,
            "), ended AS (
                 UPDATE run r SET
                     status = CASE WHEN due.unresolved THEN 'needs_attention'::run_status
                                   ELSE 'failed'::run_status END,
                     failure_code = CASE WHEN NOT due.unresolved THEN '",
            $code,
            "' END,
                     failure_reason = CASE WHEN NOT due.unresolved AND '",
            $code,
            "' = 'deadline_exceeded' THEN 'deadline' END,
                     failure_message = CASE WHEN NOT due.unresolved THEN '",
            $message,
            "' END,
                     attention = CASE WHEN due.unresolved THEN 'recovery_unsupported' END,
                     attention_at = CASE WHEN due.unresolved THEN clock_timestamp() END,
                     finished_at = CASE WHEN NOT due.unresolved THEN clock_timestamp() END,
                     durable_fence = CASE WHEN durable_fence IS NOT NULL THEN fence + 1 END,
                     fence = fence + 1, gateway_fenced_token = NULL,
                     lease_owner = NULL, lease_expires_at = NULL,",
            $($cleanup,)?
            "
                     last_event_seq = last_event_seq + 1 + (due.tool_call_id IS NOT NULL)::int, updated_at = clock_timestamp()
                 FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)
                 RETURNING r.application_id, r.id, r.last_event_seq, r.status, r.failure_code,
                           r.failure_message, r.failure_reason, r.fence - 1 AS previous_fence,
                           due.tool_call_id, due.unresolved
             ), stopped_wait AS (
                 UPDATE run_partial_turn p SET fence=e.previous_fence+1 FROM ended e
                 WHERE (p.application_id,p.run_id,p.fence)=(e.application_id,e.id,e.previous_fence)
             ), attempts AS (
                 UPDATE attempt a SET ended_at = clock_timestamp() FROM ended e
                 WHERE (a.run_id, a.fence) = (e.id, e.previous_fence) AND a.ended_at IS NULL
             ), permits AS (
                 DELETE FROM provider_run_permit p USING ended e
                 WHERE (p.application_id, p.run_id, p.fence) = (e.application_id, e.id, e.previous_fence)
             ), undispatched AS (
                 DELETE FROM outbox o USING ended e WHERE o.run_id = e.id AND o.topic = 'run.dispatch'
             ), closed AS (
                 INSERT INTO run_event (application_id, run_id, seq, type, payload)
                 SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                        jsonb_build_object('toolCallId', tool_call_id,
                            'outcome', CASE WHEN unresolved THEN 'uncertain' ELSE 'failed' END)
                 FROM ended WHERE tool_call_id IS NOT NULL
             )
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, id, last_event_seq,
                    CASE WHEN status = 'failed' THEN 'run.failed' ELSE 'status.changed' END,
                    CASE WHEN status = 'failed'
                         THEN jsonb_build_object('failure', jsonb_strip_nulls(jsonb_build_object(
                                  'code', failure_code, 'message', failure_message, 'reason', failure_reason)))
                         ELSE '{\"status\":\"needs_attention\"}'::jsonb END
             FROM ended RETURNING application_id, run_id"
        )
    };
}

// The ledger has locked the owning runs. A parent can still be running, or
// queued for a continuation, when a different branch loses a write result.
pub(crate) async fn stop_child_owner(
    conn: &mut PgConnection,
    app: Uuid,
    root: Uuid,
    owner: Uuid,
) -> Result<bool, StoreError> {
    let ended = query(end_parked_runs_sql!(
        "SELECT r.application_id,r.id,true AS unresolved,
                coalesce(parked_tool_call(r.application_id,r.id)::text,
                    (SELECT CASE WHEN type='tool.requested' THEN payload->>'toolCallId' END
                     FROM run_event WHERE (application_id,run_id)=($1,$3)
                       AND type IN ('tool.requested','tool.completed') ORDER BY seq DESC LIMIT 1)) AS tool_call_id
           FROM run r WHERE (r.application_id,r.execution_root_id,r.id)=($1,$2,$3)
             AND r.status IN ('running','queued','waiting_mcp_task')",
        "internal",
        "The child run needs attention.",
        "wait_generation=NULL, gateway_write_in_flight=NULL, box_mutation_in_flight=NULL,
         box_preparation_id=NULL, box_preparation_expires_at=NULL,"
    )).bind(app).bind(root).bind(owner).execute(conn).await?;
    Ok(ended.rows_affected() == 1)
}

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

#[derive(Debug, PartialEq, Eq)]
pub enum Parked {
    /// The split has already been collected. The caller still owns the run.
    Immediate(serde_json::Value),
    WorkflowRefused(crate::workflows::CallRefusal),
    Parked,
    /// The run lost its fence or its lease expired. Nothing was written.
    FenceLost,
    /// Cancellation was requested before the run parked. Nothing was written.
    CancelRequested,
    /// The run's execution deadline passed before it parked. Nothing was written.
    DeadlineExceeded,
    /// The task's server was deleted before the run could park.
    ServerUnavailable,
    /// A sandbox mutation or another write is in flight, or the write is not `sent`. Nothing was
    /// written.
    Refused,
}

#[derive(FromRow)]
struct ParkCheck {
    live: bool,
    cancel_requested: bool,
    execution_deadline_at: Option<DateTime<Utc>>,
    checked_at: DateTime<Utc>,
    write_clear: bool,
}

// The pause trigger also locks the workflow. Match answer retries' order
// (server, workflow, step run) for both initial and follow-up questions.
pub(crate) async fn lock_input_workflow(
    tx: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
) -> Result<(), StoreError> {
    query("SELECT w.id FROM workflow w JOIN run r ON (r.application_id,r.workflow_id)=(w.application_id,w.id)
           WHERE (r.application_id,r.id)=($1,$2) FOR NO KEY UPDATE OF w")
        .bind(app.0).bind(run.0).execute(tx).await?;
    Ok(())
}

pub(crate) async fn lock_for_park(
    tx: &mut PgConnection,
    run: RunFence,
    server_id: Option<Uuid>,
    operation_id: Option<Uuid>,
    tool_call_id: Uuid,
    authorizing: bool,
    input: bool,
) -> Result<Parked, StoreError> {
    let app = run.application_id;
    // Serialize with server deletion before taking the run lock. The weaker lock still
    // allows inserts that reference the server while deletion is closing parked runs.
    let server: Option<Uuid> = query_scalar(
        "SELECT id FROM mcp_server WHERE (application_id, id) = ($1, $2) FOR NO KEY UPDATE",
    )
    .bind(app.0)
    .bind(server_id)
    .fetch_optional(&mut *tx)
    .await?;
    if input {
        lock_input_workflow(tx, app, run.run_id).await?;
    }
    // A write's tool.requested sets box_mutation_in_flight to its tool_call_id; parking hands
    // that record off to its gateway_operation row in task_pending.
    let check: Option<ParkCheck> = query_as(
        "WITH locked AS MATERIALIZED (
             SELECT status, lease_expires_at, cancel_requested_at, execution_deadline_at,
                    box_mutation_in_flight, gateway_write_in_flight
             FROM run WHERE (application_id, id, fence) = ($1, $2, $3)
             FOR NO KEY UPDATE
         )
         SELECT status = 'running' AND COALESCE(lease_expires_at > clock_timestamp(), false) AS live,
                cancel_requested_at IS NOT NULL AS cancel_requested,
                execution_deadline_at, clock_timestamp() AS checked_at,
                (box_mutation_in_flight IS NULL
                 OR (($4::uuid IS NOT NULL OR $6) AND box_mutation_in_flight = $5))
                AND gateway_write_in_flight IS NOT DISTINCT FROM $4 AS write_clear
         FROM locked",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(operation_id)
    .bind(tool_call_id)
    .bind(authorizing)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(check) = check else {
        return Ok(Parked::FenceLost);
    };
    if !check.live {
        return Ok(Parked::FenceLost);
    }
    if check.cancel_requested {
        return Ok(Parked::CancelRequested);
    }
    if check
        .execution_deadline_at
        .is_some_and(|deadline| deadline <= check.checked_at)
    {
        return Ok(Parked::DeadlineExceeded);
    }
    if server_id.is_some() && server.is_none() {
        return Ok(Parked::ServerUnavailable);
    }
    Ok(if check.write_clear {
        Parked::Parked
    } else {
        Parked::Refused
    })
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
    partial: Option<&crate::session_history::PartialTurn>,
) -> Result<Parked, StoreError> {
    use patina_tools::InputWait;
    let app = run.application_id;
    let mut tx = pool.begin().await?;
    let workflow = matches!(destination, Destination::Workflow { .. });
    let member = matches!(destination, Destination::Member(_));
    let children = matches!(destination, Destination::Children { .. });
    if workflow || member {
        crate::sessions::lock_application_for_admission(
            &mut tx,
            app,
            crate::sessions::AdmissionLock::Exclusive,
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
    let ledger = crate::ledger::Guard::for_fence(&mut tx, run).await?;
    if let Some(guard) = &ledger
        && let Some(a) = guard.authority()
    {
        use patina_runtime::authority::Right;
        let allowed = match &destination {
            Destination::Workflow { .. } | Destination::Children { .. } => guard.shared(),
            Destination::Member(_) => {
                guard.shared()
                    && guard.is_root()
                    && guard.permits_tool(patina_tools::team::NAME, false)
                    && a.permissions
                        .rights
                        .contains(&Right::Coordinate("assign".into()))
            }
            Destination::Input(InputWait::Questions(_)) => {
                a.permissions.rights.contains(&Right::Ask)
            }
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
    }
    if let Some(guard) = &ledger
        && matches!(destination, Destination::Input(InputWait::Questions(_)))
    {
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
        let Some(guard) = &ledger else {
            return Ok(Parked::Refused);
        };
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
        && !crate::teams::park(&mut tx, run, call, any).await?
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
        use crate::workflows::calls::Start;
        let decision = Box::pin(crate::workflows::calls::start(
            &mut tx, run, call, snapshot, index, digest, input,
        ))
        .await?;
        if let Start::Refused(reason) = decision {
            tx.rollback().await?;
            return Ok(Parked::WorkflowRefused(reason));
        }
    }
    if let Destination::Input(wait) = destination
        && !crate::run_inputs::prepare(&mut tx, run, call, wait).await?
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
    if member && ledger.is_none() {
        query("UPDATE run r SET paused_budget=j.paused_budget,execution_deadline_at=NULL FROM team_job j
          WHERE (r.application_id,r.id)=($1,$2) AND (j.application_id,j.id)=($1,$2) AND j.paused_budget IS NOT NULL")
          .bind(app.0).bind(run.run_id.0).execute(&mut *tx).await?;
    }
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
    if let Some(guard) = ledger {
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
    }
    if let Some(partial) = partial {
        partial.stage(&mut tx, run).await?;
    }
    tx.commit().await?;
    Ok(Parked::Parked)
}

pub(crate) async fn end_attempt(tx: &mut PgConnection, run: RunFence) -> Result<(), StoreError> {
    let app = run.application_id;
    query(
        "UPDATE attempt a SET ended_at = clock_timestamp() FROM run r
         WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3)
           AND (a.run_id, a.fence) = (r.id, r.fence)",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .execute(&mut *tx)
    .await?;
    query("DELETE FROM provider_run_permit WHERE (application_id, run_id) = ($1, $2)")
        .bind(app.0)
        .bind(run.run_id.0)
        .execute(&mut *tx)
        .await?;
    Ok(())
}

async fn status_changed(
    conn: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
    seq: i32,
    status: &str,
) -> Result<(), StoreError> {
    query(
        "INSERT INTO run_event (application_id, run_id, seq, type, payload)
         VALUES ($1, $2, $3, 'status.changed', jsonb_build_object('status', $4::text))",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(seq)
    .bind(status)
    .execute(conn)
    .await?;
    Ok(())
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
                       AND r.execution_policy_version = ANY($2) AND (r.execution_node_id IS NULL OR EXISTS(SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id) AND (e.kind='run' OR e.ledger_format=2))))
           AND ($1::uuid IS NULL OR application_id = $1)",
    )
    .bind(application.map(|app| app.0))
    .bind(crate::execution::MAINTENANCE_POLICIES)
    .execute(pool)
    .await?;
    let key = key()?;
    let rows: Vec<ClaimRow> = query_as(
        "WITH due AS (
             SELECT t.application_id, t.run_id FROM run_mcp_task t
             JOIN run r ON (r.application_id, r.id) = (t.application_id, t.run_id)
             WHERE t.next_poll_at <= clock_timestamp() AND r.execution_policy_version = ANY($5) AND (r.execution_node_id IS NULL OR EXISTS(SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id) AND (e.kind='run' OR e.ledger_format=2)))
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
    .bind(crate::execution::MAINTENANCE_POLICIES)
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
        crate::session_history::finish_wait(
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
    if let Some(guard) = ledger
        && !guard.sync_wait(&mut tx, claim.run_id, None).await?
    {
        return Ok(Recorded::Stale);
    }
    tx.commit().await?;
    Ok(Recorded::Recorded)
}

pub(crate) async fn wake(
    conn: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
) -> Result<(), StoreError> {
    let seq: i32 = query_scalar(
        "UPDATE run SET status = 'queued', last_event_seq = last_event_seq + 1,
                updated_at = clock_timestamp()
         WHERE (application_id, id) = ($1, $2) AND status = 'waiting_mcp_task'
         RETURNING last_event_seq",
    )
    .bind(app.0)
    .bind(run.0)
    .fetch_one(&mut *conn)
    .await?;
    query(
        "INSERT INTO outbox (run_id, topic, eligible_at)
         SELECT id, 'run.dispatch', now()
         FROM run WHERE (application_id, id) = ($1, $2)",
    )
    .bind(app.0)
    .bind(run.0)
    .execute(&mut *conn)
    .await?;
    status_changed(conn, app, run, seq, "queued").await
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
    if let Some(guard) =
        crate::ledger::Guard::lock(&mut tx, claim.application_id, claim.run_id).await?
        && guard.deadline(&mut tx).await?.is_none()
    {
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

fn checkpoint_aad(run: RunFence, call: Uuid, binding: Option<(Uuid, i32)>) -> String {
    let mut value = aad(run.application_id, run.run_id, CHECKPOINT);
    if let Some((generation, fence)) = binding {
        use std::fmt::Write;
        let _ = write!(value, "\nbox/v1/{generation}/{fence}/{call}");
    }
    value
}

/// The agent has already yielded its turn for workspace export. After a
/// refused admission, immediately queue that saved turn with a rejection.
/// No child, wait generation, credit hold or waiting status is created.
pub async fn reject_workflow(
    pool: &PgPool,
    run: RunFence,
    call: Uuid,
    checkpoint: &str,
    reason: crate::workflows::CallRefusal,
    partial: Option<&crate::session_history::PartialTurn>,
) -> Result<Parked, StoreError> {
    let mut tx = pool.begin().await?;
    if let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await?
        && (!guard.shared()
            || !guard
                .sync_wait(&mut tx, run.run_id, Some(run.fence))
                .await?)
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
        crate::workflows::CallRefusal::PlanLimitExceeded(details) => json!({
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

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
pub enum WorkflowResume {
    Delivered,
    Rejected,
}

/// The saved turn and what its task produced, for the run that resumed.
pub struct Resume {
    pub workflow: Option<WorkflowResume>,
    pub box_call: bool,
    pub tool_call_id: Uuid,
    pub server_id: Uuid,
    /// The write the call carries, `sent` again under the resumed fence and in flight, so it
    /// is settled the way any external write is.
    pub operation_id: Option<Uuid>,
    pub checkpoint: Zeroizing<String>,
    pub outcome: Zeroizing<String>,
}

#[derive(FromRow, serde::Deserialize, serde::Serialize)]
struct ResumeRow {
    #[serde(default)]
    #[sqlx(default)]
    workflow: Option<sqlx::types::Json<WorkflowResume>>,
    #[sqlx(default)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    box_binding: Option<(Uuid, i32)>,
    tool_call_id: Uuid,
    server_id: Uuid,
    operation_id: Option<Uuid>,
    sealed_state: String,
    sealed_outcome: String,
    #[serde(default)]
    durable: bool,
}

/// Moves a ready task into the ledger, where it remains available to a recovered claim.
///
/// # Errors
/// Returns an error when the database fails, the grant key is missing, or either part does not
/// open for this run.
#[expect(
    clippy::too_many_lines,
    reason = "Keep the fenced checkpoint transaction and its rollback paths together"
)]
pub async fn take_resume(pool: &PgPool, run: RunFence) -> Result<Option<Resume>, StoreError> {
    let mut tx = pool.begin().await?;
    if let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await?
        && !guard.permits(&mut tx, run).await?
    {
        return Ok(None);
    }
    lock_run_fence(&mut tx, run).await?;
    let row: Option<ResumeRow> = query_as(
        "WITH taken AS (
             DELETE FROM run_mcp_task t USING run r
              WHERE (t.application_id, t.run_id) = ($1, $2) AND t.phase = 'ready'
                AND (r.application_id, r.id, r.fence) = (t.application_id, t.run_id, $3)
                AND r.status = 'running' AND r.lease_expires_at > clock_timestamp()
              RETURNING t.application_id, t.run_id, t.tool_call_id, t.server_id, t.operation_id,
                        t.sealed_outcome, r.durable_fence IS NOT NULL AS durable
         ), saved AS (
             DELETE FROM run_agent_checkpoint c USING taken
              WHERE (c.application_id, c.run_id) = (taken.application_id, taken.run_id)
              RETURNING c.sealed_state
         )
         SELECT taken.tool_call_id, taken.server_id, taken.operation_id,
                COALESCE((SELECT sealed_state FROM saved), (SELECT s.payload->>'state' FROM run_step s
                          WHERE (s.application_id, s.run_id) = (taken.application_id, taken.run_id)
                            AND s.kind = 'park' AND s.format = 1
                          ORDER BY s.sequence DESC LIMIT 1)) AS sealed_state,
                taken.sealed_outcome, taken.durable
         FROM taken",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    let pending_box: Option<(Uuid, Uuid, i32)> = query_as(
        "SELECT box_wait_tool_call_id,wait_generation,box_wait_fence FROM run
         WHERE (application_id,id,fence)=($1,$2,$3) AND status='running'
           AND box_attached_fence=fence AND box_wait_tool_call_id IS NOT NULL AND NOT box_resume_consumed
           AND lease_expires_at>clock_timestamp()",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    let mut workflow = None;
    let mut replay_required = false;
    let local = if let Some((call, generation, fence)) = pending_box {
        query(
            "UPDATE run SET box_resume_consumed=true
               WHERE (application_id,id,fence)=($1,$2,$3)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .execute(&mut *tx)
        .await?;
        Some((call, None, String::new(), Some((generation, fence))))
    } else if row.is_none()
        && let Some((call, sealed, kind, required)) =
            crate::workflows::calls::consume(&mut tx, run).await?
    {
        workflow = Some(sqlx::types::Json(kind));
        replay_required = required;
        let text = key()?.open(
            &sealed,
            aad(run.application_id, run.run_id, OUTCOME).as_bytes(),
        )?;
        Some((
            call,
            None,
            crate::teams::revalidate(&mut tx, run, call, &text).await?,
            None,
        ))
    } else if row.is_none()
        && let Some((call, operation, result)) = crate::run_inputs::consume(&mut tx, run).await?
    {
        Some((call, operation, serde_json::to_string(&result)?, None))
    } else {
        None
    };
    let row = if let Some((tool_call_id, operation_id, result, box_binding)) = local {
        let (sealed_state, durable): (String, bool) = query_as(
            "WITH saved AS (
                 DELETE FROM run_agent_checkpoint
                 WHERE (application_id, run_id) = ($1, $2)
                 RETURNING sealed_state
             )
             SELECT COALESCE((SELECT sealed_state FROM saved), (
                        SELECT payload->>'state' FROM run_step
                        WHERE (application_id, run_id) = ($1, $2)
                          AND kind = 'park' AND format = 1
                        ORDER BY sequence DESC LIMIT 1
                    )), durable_fence IS NOT NULL
             FROM run WHERE (application_id, id) = ($1, $2)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .fetch_one(&mut *tx)
        .await?;
        let sealed_outcome = key()?.seal(
            &result,
            aad(run.application_id, run.run_id, OUTCOME).as_bytes(),
        )?;
        Some(ResumeRow {
            workflow,
            box_binding,
            tool_call_id,
            server_id: Uuid::nil(),
            operation_id,
            sealed_state,
            sealed_outcome,
            durable,
        })
    } else {
        row
    };
    let row = if let Some(row) = row {
        if row.durable {
            match append_locked(&mut tx, run, StepKind::Resume, &json!(row)).await? {
                AppendStep::CancelRequested | AppendStep::FenceLost => return Ok(None),
                // A split collection or nested call cannot be repeated to reconstruct the result.
                AppendStep::PayloadTooLarge if replay_required => {
                    return Err(StoreError::ResumeTooLarge);
                }
                AppendStep::Committed | AppendStep::PayloadTooLarge => {}
            }
        }
        if row.durable
            && row.operation_id.is_some()
            && append_locked(
                &mut tx,
                run,
                StepKind::ToolIntent,
                &json!({
                    "eventId": row.tool_call_id
                }),
            )
            .await?
                != AppendStep::Committed
        {
            return Ok(None);
        }
        row
    } else {
        // Select the latest park/resume boundary before checking the fence.
        // Filtering first can replay a previous wait after consuming a newer one.
        let saved: Option<sqlx::types::Json<ResumeRow>> = query_scalar(
            "SELECT s.payload FROM run r CROSS JOIN LATERAL (
                 SELECT kind,format,fence,payload FROM run_step
                 WHERE (application_id,run_id)=(r.application_id,r.id)
                   AND kind IN ('request_snapshot','park','task_resume')
                 ORDER BY sequence DESC LIMIT 1
             ) s
             WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3) AND r.status = 'running'
               AND r.lease_expires_at > clock_timestamp() AND s.fence < r.fence
               AND s.kind = 'task_resume' AND s.format = 1",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(saved) = saved else {
            return Ok(None);
        };
        return open_resume(&saved.0, run).map(Some);
    };
    if let Some(operation) = row.operation_id {
        query(
            "UPDATE gateway_operation SET state = 'sent', fence = $3
             WHERE (application_id, run_id, id) = ($1, $2, $4) AND state = 'task_pending'",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(operation)
        .execute(&mut *tx)
        .await?;
        query(
            "UPDATE run SET gateway_write_in_flight = $4
             WHERE (application_id, id, fence) = ($1, $2, $3)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(operation)
        .execute(&mut *tx)
        .await?;
    }
    let resume = open_resume(&row, run)?;
    tx.commit().await?;
    Ok(Some(resume))
}

fn open_resume(row: &ResumeRow, run: RunFence) -> Result<Resume, StoreError> {
    let key = key()?;
    let resume = Resume {
        workflow: row.workflow.as_ref().map(|v| v.0),
        box_call: row.box_binding.is_some(),
        checkpoint: key.open(
            &row.sealed_state,
            checkpoint_aad(run, row.tool_call_id, row.box_binding).as_bytes(),
        )?,
        outcome: key.open(
            &row.sealed_outcome,
            aad(run.application_id, run.run_id, OUTCOME).as_bytes(),
        )?,
        tool_call_id: row.tool_call_id,
        server_id: row.server_id,
        operation_id: row.operation_id,
    };
    Ok(resume)
}

/// Ends parked runs, and runs queued to resume, whose execution budget ran out: `failed` with
/// `deadline_exceeded`, or `needs_attention` while a write's result is still unknown. Their
/// open tool call is closed in the same statement.
///
/// # Errors
/// Returns an error when the database fails.
pub async fn expire_parked(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<u64, StoreError> {
    crate::run_inputs::expire(pool, application).await?;
    let mut tx = pool.begin().await?;
    let written = query_as::<_, (Uuid, Uuid)>(end_parked_runs_sql!(
        "SELECT r.application_id, r.id, parked_tool_call(r.application_id, r.id) AS tool_call_id,
                EXISTS (SELECT FROM gateway_operation o
                        WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                          AND o.state = 'task_pending') AS unresolved
         FROM run r
         WHERE r.status IN ('waiting_mcp_task', 'queued')
           AND r.execution_policy_version = ANY($2)
           AND r.execution_deadline_at <= clock_timestamp()
           AND parked_tool_call(r.application_id, r.id) IS NOT NULL
           AND ($1::uuid IS NULL OR r.application_id = $1)
         ORDER BY r.execution_deadline_at, r.id LIMIT 100
         FOR NO KEY UPDATE OF r SKIP LOCKED",
        "deadline_exceeded",
        "The run ran out of execution time before the tool call resumed."
    ))
    .bind(application.map(|app| app.0))
    .bind(crate::execution::LEGACY_POLICIES)
    .fetch_all(&mut *tx)
    .await?;
    let count = finish_waits(&mut tx, written).await?;
    tx.commit().await?;
    Ok(count)
}

/// Ends every run parked on, or woken from, a task of `server_id` in the caller's transaction,
/// before deleting the server.
pub(crate) async fn end_for_server(
    tx: &mut PgConnection,
    app: ApplicationId,
    server_id: Uuid,
) -> Result<u64, StoreError> {
    // A worker can claim a woken run before taking its checkpoint. Lock its run first,
    // then re-read the task to see whether that worker already took it.
    query(
        "SELECT r.id FROM run r
         WHERE r.application_id = $1
           AND r.status IN ('waiting_mcp_task', 'queued', 'running')
           AND (EXISTS (SELECT FROM run_mcp_task t
                        WHERE (t.application_id, t.run_id, t.server_id) = ($1, r.id, $2)
                          AND t.phase IN ('working', 'ready'))
                OR (r.sealed_continuation IS NOT NULL AND EXISTS (
                    SELECT FROM run_input i WHERE (i.application_id, i.run_id, i.server_id, i.wait_generation)
                        = ($1, r.id, $2, r.wait_generation))))
         ORDER BY r.id FOR NO KEY UPDATE OF r",
    )
    .bind(app.0)
    .bind(server_id)
    .execute(&mut *tx)
    .await?;
    let written = query_as::<_, (Uuid,Uuid)>(end_parked_runs_sql!(
        "SELECT r.application_id, r.id, parked_tool_call(r.application_id, r.id) AS tool_call_id,
                EXISTS (SELECT FROM gateway_operation o
                        WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                          AND o.state = 'task_pending') AS unresolved
         FROM run r WHERE r.application_id = $1
           AND r.status IN ('waiting_mcp_task', 'queued', 'running')
           AND (EXISTS (SELECT FROM run_mcp_task t
                        WHERE (t.application_id, t.run_id, t.server_id) = ($1, r.id, $2)
                          AND t.phase IN ('working', 'ready') FOR NO KEY UPDATE OF t)
                OR (r.sealed_continuation IS NOT NULL AND EXISTS (
                    SELECT FROM run_input i WHERE (i.application_id, i.run_id, i.server_id, i.wait_generation)
                        = ($1, r.id, $2, r.wait_generation))))
         ORDER BY r.id",
        "tool_gateway_unavailable",
        "The MCP server for the parked call was deleted."
    ))
    .bind(app.0)
    .bind(server_id)
    .fetch_all(&mut *tx)
    .await?;
    finish_waits(tx, written).await
}

async fn finish_waits(conn: &mut PgConnection, rows: Vec<(Uuid, Uuid)>) -> Result<u64, StoreError> {
    let count = rows.len() as u64;
    for (app, id) in rows {
        crate::session_history::finish_wait(conn, ApplicationId(app), RunId(id)).await?;
    }
    Ok(count)
}

/// Where and how a supervisor reaches a claimed task's server.
pub struct TaskServer {
    pub url: String,
    pub credential: crate::gateway::external::LiveCredential,
    /// The operator's limit on concurrent requests to the server, which task requests share
    /// with tool calls.
    pub max_concurrent_calls: i16,
}

/// Outcome of resolving a claimed task's server and credential.
pub enum TaskServerLookup {
    Available(TaskServer),
    /// The claim expired, was taken over, or the task left the claimed phase.
    Stale,
    /// The claim holds, but the server or its credential is no longer available to this run.
    Unavailable,
}

#[derive(FromRow)]
struct TaskServerRow {
    url: Option<String>,
    available: bool,
    auth_mode: Option<String>,
    sealed_bearer: Option<String>,
    bearer_expires_at: Option<DateTime<Utc>>,
    connection_id: Option<Uuid>,
    max_concurrent_calls: Option<i16>,
}

/// The claimed task's server, distinguishing a lost claim from a server or credential that is no
/// longer available to the run.
///
/// # Errors
/// Returns an error when the database fails or a sealed bearer does not open.
pub async fn task_server(
    pool: &PgPool,
    claim: &TaskClaim,
    owner: &str,
) -> Result<TaskServerLookup, StoreError> {
    let mut tx = pool.begin().await?;
    if !claim.cancel
        && let Some(guard) =
            crate::ledger::Guard::lock(&mut tx, claim.application_id, claim.run_id).await?
        && guard.deadline(&mut tx).await?.is_none()
    {
        return Ok(TaskServerLookup::Stale);
    }
    let row: Option<TaskServerRow> = query_as(
        "SELECT s.url,
                COALESCE(
                    m.server_id IS NOT NULL
                    AND s.id IS NOT NULL
                    AND s.enabled
                    AND s.url = t.server_url
                    AND (m.bearer_expires_at IS NULL OR m.bearer_expires_at > clock_timestamp())
                    AND m.auth_mode = ANY(s.auth_modes)
                    AND CASE m.auth_mode
                        WHEN 'oauth_connection' THEN EXISTS (
                            SELECT FROM mcp_oauth_connection c
                             WHERE (c.application_id, c.id) = (m.application_id, m.connection_id)
                               AND c.status = 'active'
                               AND (t.grant_generation IS NULL OR c.grant_generation = t.grant_generation)
                               AND (c.issuer, c.resource) = (s.oauth_issuer, s.oauth_resource))
                        ELSE true
                    END,
                    false
                ) AS available,
                m.auth_mode, m.sealed_bearer, m.bearer_expires_at, m.connection_id,
                s.max_concurrent_calls
         FROM run_mcp_task t
         LEFT JOIN run_mcp_server m ON (m.application_id, m.run_id, m.server_id)
                                     = (t.application_id, t.run_id, t.server_id)
         LEFT JOIN mcp_server s ON (s.application_id, s.id) = (t.application_id, t.server_id)
         WHERE (t.application_id, t.run_id) = ($1, $2)
           AND t.claim_owner = $3 AND t.claim_generation = $4
           AND t.claim_until > clock_timestamp()
           AND ($5 OR EXISTS(SELECT FROM run r WHERE (r.application_id,r.id)=(t.application_id,t.run_id) AND execution_external_allowed(r,s,m,false)))
           AND t.phase = CASE WHEN $5 THEN 'cancelling' ELSE 'working' END",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(owner)
    .bind(claim.generation)
    .bind(claim.cancel)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Ok(TaskServerLookup::Stale);
    };
    let Some(url) = row.url.filter(|_| row.available) else {
        return Ok(TaskServerLookup::Unavailable);
    };
    let credential = match (
        row.auth_mode.as_deref(),
        row.connection_id,
        row.sealed_bearer,
    ) {
        (Some("oauth_connection"), Some(connection), None) => {
            crate::gateway::external::LiveCredential::Connection(connection)
        }
        (Some("caller_bearer"), None, Some(sealed)) => {
            crate::gateway::external::LiveCredential::Bearer {
                token: crate::gateway::external::open_bearer(
                    &key()?,
                    claim.application_id,
                    claim.run_id,
                    claim.server_id,
                    &sealed,
                )?,
                expires_at: row.bearer_expires_at,
            }
        }
        (Some("none"), None, None) => crate::gateway::external::LiveCredential::None,
        (Some("application_secret"), None, None) => {
            let Some((generation, headers)) = crate::gateway::external::open_secret_headers(
                pool,
                claim.application_id,
                claim.server_id,
                &url,
            )
            .await?
            else {
                return Ok(TaskServerLookup::Unavailable);
            };
            crate::gateway::external::LiveCredential::SecretHeaders {
                generation,
                headers,
            }
        }
        _ => return Ok(TaskServerLookup::Unavailable),
    };
    Ok(TaskServerLookup::Available(TaskServer {
        url,
        credential,
        max_concurrent_calls: row.max_concurrent_calls.unwrap_or(1),
    }))
}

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
    let round = crate::run_inputs::Round {
        tool_call_id: claim.tool_call_id,
        server_id: claim.server_id,
        // Rounds 1 to 4 belong to questions the call asked before it became a task.
        round: rounds + 5,
        requests: &fresh,
    };
    if rounds >= 4 || !crate::run_inputs::open_in(&mut tx, run, &round, true).await? {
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
    if let Some(guard) = ledger
        && !guard.sync_wait(&mut tx, claim.run_id, None).await?
    {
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
    if let Some(guard) =
        crate::ledger::Guard::lock(&mut tx, claim.application_id, claim.run_id).await?
        && guard.deadline(&mut tx).await?.is_none()
    {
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
    let answers = crate::run_inputs::elicitation_answers(&mut tx, run, generation).await?;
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
