use super::*;

#[tokio::test]
async fn expired_queue_entry_fails_without_an_attempt() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    query(
        "UPDATE run SET created_at = clock_timestamp() - interval '1 hour'
           WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        expire_queued_runs(&fixture.pool, Some(fixture.app), QUEUE).await?,
        1
    );
    assert_eq!(
        fixture.snapshot(run).await?.failure_code.as_deref(),
        Some("queue_timeout")
    );
    assert_eq!(fixture.events(run).await?.last().unwrap().1, "run.failed");
    Ok(())
}

#[tokio::test]
async fn profile_queue_timeout_keeps_a_run_waiting_past_the_worker_default() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query(
        "UPDATE profile_revision SET settings = settings || '{\"queueTimeoutMs\":86400000}'
           WHERE profile_id = $1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let run = fixture.enqueue(10_000).await?;
    query(
        "UPDATE run SET created_at = clock_timestamp() - interval '1 hour'
           WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;

    let before = root_locker(&fixture, run).await?;
    assert_eq!(
        expire_queued_runs(&fixture.pool, Some(fixture.app), QUEUE).await?,
        0
    );
    assert_eq!(
        patina_store::execution::expire_parked_runs(&fixture.pool, Some(fixture.app), 100).await?,
        0
    );
    assert_eq!(root_locker(&fixture, run).await?, before);
    let worker = fixture.registration(true).await?;
    let claimed = claim_run(&fixture.pool, &worker, Some(fixture.app), LEASE, QUEUE).await?;
    assert_eq!(claimed.map(|claim| claim.fence.run_id), Some(run));
    Ok(())
}
