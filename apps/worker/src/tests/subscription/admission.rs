use super::*;

#[tokio::test]
async fn missing_subscription_key_leaves_subscription_run_queued() -> TestResult {
    let (fixture, _, _) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let run = fixture.enqueue(10_000).await?;
    let worker = fixture.registration(true).await?;
    assert!(
        claim_run(&fixture.pool, &worker, Some(fixture.app), LEASE, QUEUE)
            .await?
            .is_none()
    );
    assert_eq!(fixture.snapshot(run).await?.status, "queued");
    Ok(())
}

#[tokio::test]
async fn admission_rechecks_the_application_subscription_permission() -> TestResult {
    let fixture = Fixture::new(Some("chatgpt:")).await?;
    let session = fixture.session().await?;
    query("UPDATE application SET allow_subscription = false WHERE id = $1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    assert!(matches!(
        fixture.submit(session, 10_000).await?,
        AcceptRunOutcome::PolicyRefused(patina_store::PolicyRefusal::SubscriptionNotAllowed),
    ));
    Ok(())
}
