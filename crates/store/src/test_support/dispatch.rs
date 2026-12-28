use patina_contracts::ApplicationId;
use sqlx::PgPool;

use crate::{
    StoreError,
    box_capacity::hosting::{BoxHosting, Dispatch},
    execution::{dispatch_run_with_session_host, fleet::WorkerRegistration},
    run::claim::ClaimedRun,
};

/// Claim work without a box host. Only idle dispatch returns None.
///
/// # Panics
/// Panics if dispatch asks this worker to prepare a box.
pub async fn claim_run(
    pool: &PgPool,
    worker: &WorkerRegistration,
    application: Option<ApplicationId>,
    lease_ms: i32,
    max_queue_ms: i32,
) -> Result<Option<ClaimedRun>, StoreError> {
    match dispatch_run_with_session_host(
        pool,
        worker,
        application,
        lease_ms,
        max_queue_ms,
        None,
        None,
    )
    .await?
    {
        Dispatch::Claimed(run) => Ok(Some(*run)),
        Dispatch::Idle => Ok(None),
        Dispatch::PrepareBox(_) => panic!("dispatch requested box preparation without a box host"),
    }
}

/// Dispatch work for a worker without a session box host.
pub async fn dispatch_run(
    pool: &PgPool,
    worker: &WorkerRegistration,
    application: Option<ApplicationId>,
    lease_ms: i32,
    max_queue_ms: i32,
    box_hosting: Option<BoxHosting>,
) -> Result<Dispatch, StoreError> {
    dispatch_run_with_session_host(
        pool,
        worker,
        application,
        lease_ms,
        max_queue_ms,
        box_hosting,
        None,
    )
    .await
}
