use sqlx::{PgPool, query_scalar};

use crate::{
    StoreError,
    ledger::Guard,
    run::fence::{RunFence, lock_run_fence},
};

#[derive(Debug, PartialEq, Eq)]
pub enum LeaseState {
    Active,
    CancelRequested,
    FenceLost,
}

impl From<Option<bool>> for LeaseState {
    fn from(value: Option<bool>) -> Self {
        match value {
            Some(false) => Self::Active,
            Some(true) => Self::CancelRequested,
            None => Self::FenceLost,
        }
    }
}

pub async fn renew_lease(
    pool: &PgPool,
    run: RunFence,
    lease_ms: i32,
) -> Result<LeaseState, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = Guard::for_fence(&mut tx, run).await? else {
        return Ok(LeaseState::FenceLost);
    };
    lock_run_fence(&mut tx, run).await?;
    let cancelled: Option<bool> = query_scalar(
        "UPDATE run SET lease_expires_at = clock_timestamp() + $4 * interval '1 ms'
         WHERE application_id = $1 AND id = $2 AND fence = $3
           AND status = 'running' AND lease_expires_at > clock_timestamp()
           AND (cancel_requested_at IS NOT NULL OR box_attached_fence IS DISTINCT FROM fence OR NOT EXISTS (
               SELECT FROM session_box b WHERE (b.application_id,b.run_id)=(run.application_id,run.id)
                   AND b.state='active' AND b.retire_on_stop))
         RETURNING cancel_requested_at IS NOT NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(lease_ms)
    .fetch_optional(&mut *tx)
    .await?;
    if cancelled.is_some() && !guard.renew(&mut tx, run).await? {
        return Ok(LeaseState::CancelRequested);
    }
    tx.commit().await?;
    Ok(cancelled.into())
}

/// Makes the current claim eligible for the same recovery path as an expired lease.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn release_for_recovery(pool: &PgPool, run: RunFence) -> Result<LeaseState, StoreError> {
    let mut tx = pool.begin().await?;
    crate::ledger::Guard::for_fence(&mut tx, run).await?;
    let cancelled: Option<bool> = query_scalar(
        "UPDATE run SET lease_expires_at = clock_timestamp(), graceful_release = true
         WHERE (application_id, id, fence) = ($1, $2, $3)
           AND status = 'running'
           AND lease_expires_at > clock_timestamp()
         RETURNING cancel_requested_at IS NOT NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(cancelled.into())
}

pub async fn run_has_cancel_request(pool: &PgPool, run: RunFence) -> Result<bool, StoreError> {
    Ok(query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM run
            WHERE application_id = $1 AND id = $2 AND fence = $3
              AND status = 'running' AND lease_expires_at > clock_timestamp()
              AND cancel_requested_at IS NOT NULL
        )",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_one(pool)
    .await?)
}
