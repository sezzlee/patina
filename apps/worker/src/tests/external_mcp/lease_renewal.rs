use super::*;

async fn wait_for_blocked_renewal(pool: &PgPool, blocker_pid: i32) -> TestResult {
    timeout(super::DB_TIMEOUT, async {
        loop {
            let blocked: bool = query_scalar(
                "SELECT EXISTS (
                     SELECT 1
                     FROM pg_locks waiter
                     JOIN pg_locks holder
                       ON holder.locktype = 'transactionid'
                      AND holder.transactionid = waiter.transactionid
                      AND holder.granted
                     WHERE holder.pid = $1
                       AND waiter.locktype = 'transactionid'
                       AND NOT waiter.granted
                 )",
            )
            .bind(blocker_pid)
            .fetch_one(pool)
            .await?;
            if blocked {
                break Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    Ok(())
}

async fn park_while_lease_renewal_holds_run_lock(interrupt_first: bool) -> TestResult {
    use crate::run_error::PendingPark;

    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_with_server(&fixture).await?;
    let run = claim.fence.run_id;
    // Keep the run's lease valid across the blocked renewal so parking itself is allowed.
    query(
        "UPDATE run SET lease_expires_at = clock_timestamp() + interval '1 minute'
         WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    let mut blocker = fixture.pool.begin().await?;
    let blocker_pid: i32 = query_scalar(
        "SELECT pg_backend_pid() FROM run
         WHERE (application_id, id, fence) = ($1, $2, $3)
         FOR NO KEY UPDATE",
    )
    .bind(claim.fence.application_id.0)
    .bind(claim.fence.run_id.0)
    .bind(claim.fence.fence)
    .fetch_one(&mut *blocker)
    .await?;

    let worker = Worker::new(
        fixture.pool.clone(),
        Timing {
            concurrency: 1,
            lease_ms: LEASE,
            queue_ms: QUEUE,
            poll: Duration::from_millis(50),
            workflow_poll: Duration::from_millis(100),
            workflow_batch: 1,
            heartbeat_ms: 1_000,
            drain: Duration::from_millis(50),
            abort_grace: Duration::from_secs(5),
        },
        None,
    );
    let stop = CancellationToken::new();
    let cancel = &stop;
    let pool = &fixture.pool;
    let mut setup: TestResult = Ok(());
    let setup_ref = &mut setup;
    let supervise = worker.supervise(&claim, &stop, |agent| async move {
        if let Err(error) = wait_for_blocked_renewal(pool, blocker_pid).await {
            *setup_ref = Err(error);
            return Err(RunError::Cancelled);
        }
        if interrupt_first {
            cancel.cancel();
            agent.handover.cancelled().await;
        }
        if let Err(error) = blocker.rollback().await {
            *setup_ref = Err(error.into());
            return Err(RunError::Cancelled);
        }
        Err(RunError::Park(Box::new(PendingPark::fixture(server))))
    });
    timeout(super::DB_TIMEOUT, supervise).await?;
    setup?;
    assert_eq!(fixture.snapshot(run).await?.status, "waiting_mcp_task");
    Ok(())
}

#[tokio::test]
async fn parking_drops_an_inflight_lease_renewal_before_locking_the_run() -> TestResult {
    park_while_lease_renewal_holds_run_lock(false).await
}

#[tokio::test]
async fn parking_during_grace_drops_an_inflight_lease_renewal() -> TestResult {
    park_while_lease_renewal_holds_run_lock(true).await
}
