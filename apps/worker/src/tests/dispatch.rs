use super::*;

#[tokio::test]
async fn single_step_native_none_claims_without_a_launcher() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query("UPDATE application SET max_native_tools = 'full' WHERE id = $1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    query(
        "UPDATE profile_revision SET settings = settings || '{\"sandboxMode\":\"always\"}'
           WHERE profile_id = $1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let session = fixture.session().await?;
    let tools = serde_json::from_value(json!({"native":"none", "webSearch":{"mode":"off"}}))?;
    let outcome = accept_run(
        &fixture.pool,
        &RunAdmission {
            application_id: fixture.app,
            session_id: session,
            idempotency_key: "single-step",
            request_digest: &[0; 32],
            include_receipt: false,
            input: &json!({"kind":"text", "text":"classify"}),
            instructions: None,
            output_schema: None,
            deadline_ms: Some(30_000),
            max_output_tokens: 128,
            model: None,
            weight: 1,
            unsupported_limit: None,
            options: patina_store::runs::RunOptions {
                tools: Some(&tools),
                ..patina_store::runs::RunOptions::default()
            },
        },
    )
    .await?;
    let AcceptRunOutcome::Accepted(_) = outcome else {
        return Err("expected queued run".into());
    };
    let run = fixture.claim().await?;
    assert_eq!(run.session_id, session);
    assert!(matches!(
        run.box_tools,
        patina_store::execution::BoxToolAccess::None
    ));
    assert!(matches!(
        run.web_search,
        patina_store::execution::EffectiveWebSearch::Off
    ));
    Ok(())
}

#[tokio::test]
async fn only_one_worker_claims_and_dispatch_is_consumed() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(5_000).await?;
    let a = fixture.registration(true).await?;
    let b = fixture.registration(true).await?;
    let (a, b) = tokio::try_join!(
        claim_run(&fixture.pool, &a, Some(fixture.app), LEASE, QUEUE),
        claim_run(&fixture.pool, &b, Some(fixture.app), LEASE, QUEUE),
    )?;
    assert_ne!(a.is_some(), b.is_some());
    let claimed = a.or(b).unwrap();
    assert_eq!(claimed.fence.run_id, run);
    assert_eq!(claimed.fence.fence, 1);
    let (attempts, dispatch): (i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM attempt a WHERE a.run_id = r.id),
                (SELECT count(*) FROM outbox o WHERE o.run_id = r.id AND o.topic = 'run.dispatch')
         FROM run r WHERE r.application_id = $1 AND r.id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((attempts, dispatch), (1, 0));
    let stale = RunFence {
        fence: 0,
        ..claimed.fence
    };
    assert_eq!(
        append_run_event(
            &fixture.pool,
            stale,
            "text.started",
            &json!({"partId":"stale"})
        )
        .await?,
        LeaseState::FenceLost
    );
    assert_eq!(
        renew_lease(&fixture.pool, stale, LEASE).await?,
        LeaseState::FenceLost
    );
    assert_eq!(
        finish_run(&fixture.pool, stale, Finished::Cancelled).await?,
        FinishState::FenceLost
    );
    assert_eq!(fixture.events(run).await?.len(), 2);
    finish_run(&fixture.pool, claimed.fence, Finished::Cancelled).await?;
    Ok(())
}

#[tokio::test]
async fn missing_private_key_leaves_keyed_run_queued() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(5_000).await?;
    let worker = fixture.registration(false).await?;
    assert!(
        claim_run(&fixture.pool, &worker, Some(fixture.app), LEASE, QUEUE)
            .await?
            .is_none()
    );
    assert_eq!(fixture.snapshot(run).await?.status, "queued");
    let claimed = fixture.claim().await?;
    finish_run(&fixture.pool, claimed.fence, Finished::Cancelled).await?;
    Ok(())
}

#[tokio::test]
async fn revoked_key_blocks_the_claim() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    query("UPDATE provider_key SET revoked_at = now(), sealed_secret = NULL, key_id = NULL WHERE name = $1")
        .bind(&fixture.profile.0)
        .execute(&fixture.pool)
        .await?;
    let worker = fixture.registration(true).await?;
    assert!(
        claim_run(&fixture.pool, &worker, Some(fixture.app), LEASE, QUEUE)
            .await?
            .is_none()
    );
    assert_eq!(fixture.snapshot(run).await?.status, "queued");
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM attempt WHERE run_id=$1")
            .bind(run.0)
            .fetch_one(&fixture.pool)
            .await?,
        0
    );
    Ok(())
}
