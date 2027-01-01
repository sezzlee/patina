use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, RunId};
use sqlx::{FromRow, PgConnection, query, query_as, query_scalar};
use uuid::Uuid;

use crate::StoreError;
use crate::run::fence::RunFence;

#[derive(Debug, PartialEq, Eq)]
pub enum Parked {
    /// The split has already been collected. The caller still owns the run.
    Immediate(serde_json::Value),
    WorkflowRefused(crate::coordination::workflows::CallRefusal),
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
                AND NOT EXISTS (SELECT FROM box_job WHERE (application_id,run_id)=($1,$2) AND final_status IS NULL)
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
