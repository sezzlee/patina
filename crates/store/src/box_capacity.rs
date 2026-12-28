use crate::execution::{ClaimedRun, RunFence};
use sqlx::PgConnection;
use uuid::Uuid;

pub const BOX_PREPARE_TIMEOUT_MS: u32 = 150_000;
// The launcher renews heartbeats within this slice. The worker hands off
// before its hard expiry so the next fence can acquire a fresh lease.
macro_rules! lease_slice_ms {
    () => {
        600000
    };
}
pub(crate) use lease_slice_ms;
pub const LEASE_SLICE_MS: i32 = lease_slice_ms!();
const BOX_RESERVATION_MS: u32 = BOX_PREPARE_TIMEOUT_MS + 10_000;

// Durable demand follows this run through subsequent parks and lease recovery.
macro_rules! needs_box {
    () => {
        "((coalesce(p.settings->>'sandboxMode','off') = 'always'
            OR (coalesce(p.settings->>'sandboxMode','off') = 'on_demand' AND r.box_demanded_at IS NOT NULL))
           AND r.tool_overrides->>'native' IS DISTINCT FROM 'none')"
    };
}

pub(crate) use needs_box;

// Before first claim the execution clock has not started. A resumed run only
// needs a lease covering its remaining budget, including preparation.
macro_rules! box_lifetime_ms {
    () => {
        concat!("COALESCE(ceil(extract(epoch FROM r.execution_deadline_at - statement_timestamp()) * 1000), r.deadline_ms, ", $crate::box_capacity::lease_slice_ms!(), ")")
    };
}
pub(crate) use box_lifetime_ms;

/// A reservation for the next fence. The run remains queued or parked until claim.
#[derive(Clone)]
pub struct BoxCandidate {
    pub identity: RunFence,
    pub preparation_id: Uuid,
    pub deadline_ms: Option<i32>,
    pub execution_deadline_at: Option<chrono::DateTime<chrono::Utc>>,
    pub network_hosts: Vec<String>,
    pub session_box: Option<Box<crate::session::session_boxes::Reservation>>,
}

pub(crate) async fn reserve_box_preparation(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Uuid, crate::StoreError> {
    let preparation_id = Uuid::now_v7();
    sqlx::query(
        "UPDATE run SET box_preparation_id = $4,
             box_preparation_expires_at = clock_timestamp() + $5 * interval '1 ms'
         WHERE application_id = $1 AND id = $2 AND fence = $3 - 1 AND (status = 'queued' OR (status = 'waiting_mcp_task' AND box_wait_tool_call_id IS NOT NULL))",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(preparation_id)
    .bind(i64::from(BOX_RESERVATION_MS))
    .execute(tx)
    .await?;
    Ok(preparation_id)
}

pub async fn release_box_preparation(
    pool: &sqlx::PgPool,
    candidate: &BoxCandidate,
) -> Result<(), crate::StoreError> {
    let run = candidate.identity;
    let mut tx = pool.begin().await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE run SET box_preparation_id = NULL, box_preparation_expires_at = NULL
         WHERE application_id = $1 AND id = $2 AND fence = $3 - 1 AND box_preparation_id = $4",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(candidate.preparation_id)
    .execute(&mut *tx)
    .await?;
    guard.release_preparation(&mut tx, candidate).await?;
    tx.commit().await?;
    Ok(())
}

/// Count a failed startup and release its reservation atomically.
pub async fn record_box_start_failure(
    pool: &sqlx::PgPool,
    candidate: &BoxCandidate,
) -> Result<(), crate::StoreError> {
    let run = candidate.identity;
    let mut tx = pool.begin().await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(());
    };
    sqlx::query(
        "WITH target AS (
            SELECT r.application_id, r.id,
                parked_tool_call(r.application_id, r.id) AS tool_call_id,
                EXISTS (SELECT FROM gateway_operation o
                        WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                          AND o.state = 'task_pending') AS unresolved
            FROM run r
            WHERE r.application_id = $1 AND r.id = $2 AND r.fence = $3 - 1
                AND r.box_preparation_id = $4 AND r.box_preparation_expires_at > clock_timestamp()
                AND (r.execution_deadline_at IS NULL OR r.execution_deadline_at > clock_timestamp())
                AND r.status IN ('queued','waiting_mcp_task') AND r.box_start_failures < 3
            FOR NO KEY UPDATE OF r
        ), failed AS (
            UPDATE run r SET box_start_failures = r.box_start_failures + 1,
                status = CASE WHEN r.box_start_failures < 2 THEN r.status
                              WHEN target.unresolved THEN 'needs_attention'::run_status
                              ELSE 'failed'::run_status END,
                failure_code = CASE WHEN r.box_start_failures = 2 AND NOT target.unresolved
                    THEN 'internal' END,
                failure_message = CASE WHEN r.box_start_failures = 2 AND NOT target.unresolved
                    THEN 'The sandbox failed to start after three attempts.' END,
                attention = CASE WHEN r.box_start_failures = 2 AND target.unresolved
                    THEN 'recovery_unsupported' END,
                attention_at = CASE WHEN r.box_start_failures = 2 AND target.unresolved
                    THEN clock_timestamp() END,
                finished_at = CASE WHEN r.box_start_failures = 2 AND NOT target.unresolved
                    THEN clock_timestamp() END,
                fence = r.fence + (r.box_start_failures = 2 AND target.tool_call_id IS NOT NULL)::int,
                last_event_seq = r.last_event_seq
                    + (r.box_start_failures = 2)::int
                    + (r.box_start_failures = 2 AND target.tool_call_id IS NOT NULL)::int,
                box_preparation_id = NULL, box_preparation_expires_at = NULL,
                updated_at = clock_timestamp()
            FROM target WHERE (r.application_id, r.id) = (target.application_id, target.id)
            RETURNING r.application_id, r.id, r.status, r.failure_code, r.failure_message,
                r.last_event_seq, target.tool_call_id, target.unresolved
        ), remove_dispatch AS (
            DELETE FROM outbox o USING failed f
            WHERE o.run_id = f.id AND o.topic = 'run.dispatch'
                AND f.status IN ('failed', 'needs_attention')
        ), closed AS (
            INSERT INTO run_event (application_id, run_id, seq, type, payload)
            SELECT application_id, id, last_event_seq - 1, 'tool.completed',
                jsonb_build_object('toolCallId', tool_call_id,
                    'outcome', CASE WHEN unresolved THEN 'uncertain' ELSE 'failed' END)
            FROM failed
            WHERE status IN ('failed', 'needs_attention') AND tool_call_id IS NOT NULL
        )
        INSERT INTO run_event (application_id, run_id, seq, type, payload)
        SELECT application_id, id, last_event_seq,
            CASE WHEN status = 'failed' THEN 'run.failed' ELSE 'status.changed' END,
            CASE WHEN status = 'failed'
                 THEN jsonb_build_object('failure', jsonb_build_object(
                          'code', failure_code, 'message', failure_message))
                 ELSE '{\"status\":\"needs_attention\"}'::jsonb END
        FROM failed WHERE status IN ('failed', 'needs_attention')",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(candidate.preparation_id)
    .execute(&mut *tx)
    .await?;
    guard.release_preparation(&mut tx, candidate).await?;
    tx.commit().await?;
    Ok(())
}

/// What the worker's launcher can host right now.
#[derive(Clone, Copy, Debug)]
pub struct BoxHosting {
    pub max_lifetime_ms: i64,
    pub named_network: bool,
}

pub(crate) enum BoxDispatch {
    Unavailable,
    Available(BoxHosting),
    AvailableWithSession(BoxHosting, crate::session::session_boxes::SessionBoxHost),
    Ready(BoxCandidate),
}

impl BoxDispatch {
    pub(crate) fn max_lifetime_ms(&self) -> Option<i64> {
        match self {
            Self::Unavailable => None,
            Self::Available(hosting) | Self::AvailableWithSession(hosting, _) => {
                Some(hosting.max_lifetime_ms)
            }
            Self::Ready(candidate) => {
                Some(i64::from(candidate.deadline_ms.unwrap_or(LEASE_SLICE_MS)))
            }
        }
    }

    pub(crate) fn named_network(&self) -> bool {
        match self {
            Self::Unavailable => false,
            Self::Available(hosting) | Self::AvailableWithSession(hosting, _) => {
                hosting.named_network
            }
            Self::Ready(candidate) => !candidate.network_hosts.is_empty(),
        }
    }

    /// A ready box already carries the run's hosts, so it accepts exactly those.
    pub(crate) fn hosts_allowed(&self, hosts: &[String]) -> bool {
        match self {
            Self::Unavailable => false,
            Self::Available(hosting) | Self::AvailableWithSession(hosting, _) => {
                hosting.named_network || hosts.is_empty()
            }
            Self::Ready(candidate) => candidate.network_hosts == hosts,
        }
    }

    pub(crate) fn ready(&self) -> Option<&BoxCandidate> {
        match self {
            Self::Ready(candidate) => Some(candidate),
            _ => None,
        }
    }

    pub(crate) fn session_host(&self) -> Option<&crate::session::session_boxes::SessionBoxHost> {
        match self {
            Self::AvailableWithSession(_, host) => Some(host),
            _ => None,
        }
    }
}

pub enum Dispatch {
    Idle,
    Claimed(Box<ClaimedRun>),
    PrepareBox(BoxCandidate),
}

pub async fn record_operation(
    pool: &sqlx::PgPool,
    run: RunFence,
    trivial: bool,
) -> Result<(), crate::StoreError> {
    sqlx::query("UPDATE run SET box_operations=box_operations+1, box_trivial_v1=box_trivial_v1+$4::bool::int,
                 box_demanded_at=coalesce(box_demanded_at,clock_timestamp())
                 WHERE (application_id,id,fence)=($1,$2,$3) AND status='running' AND box_attached_fence=fence
                   AND lease_expires_at>clock_timestamp()")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(trivial)
        .execute(pool).await?;
    Ok(())
}
