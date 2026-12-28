use super::*;

#[tokio::test]
async fn expired_legacy_lease_needs_attention_and_old_fence_is_closed() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    query(
        "UPDATE run SET durable_fence = NULL, lease_expires_at = clock_timestamp() - interval '1 second'
           WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "needs_attention");
    assert_eq!(row.attention.as_deref(), Some("recovery_unsupported"));
    assert_eq!(
        fixture.events(run).await?.last().unwrap().2,
        json!({"status":"needs_attention"})
    );
    assert_eq!(
        finish_run(&fixture.pool, claimed.fence, Finished::Cancelled).await?,
        FinishState::FenceLost
    );
    Ok(())
}

#[tokio::test]
async fn resume_repeats_and_accounts_for_an_uncommitted_provider_call() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let model = format!("estimate-{}", uuid::Uuid::now_v7());
    fixture.neutral(json!({"model":model})).await?;
    let run = fixture.enqueue(120_000).await?;
    query(
        "INSERT INTO operator_model_price
             (provider, model, effective_from, uncached_input, cache_read, cache_write, output)
         VALUES ('openai', $1, clock_timestamp(), 10, 10, 10, 10)",
    )
    .bind(&model)
    .execute(&fixture.pool)
    .await?;
    let first = fixture.claim().await?;
    let mut provider = FakeProvider::new([Script::SlowText]);
    provider.model = model;
    let stop = CancellationToken::new();
    let worker = fixture.worker();
    let mut attempt = Box::pin(execute(&worker, &first, &stop, &provider));
    tokio::select! {
        () = &mut attempt => return Err("worker finished before the provider call could be interrupted".into()),
        () = provider.started.notified() => {}
    }
    // Simulate process loss by dropping the execution and its possible in-flight renewal.
    drop(attempt);
    assert_eq!(
        patina_store::execution::release_for_recovery(&fixture.pool, first.fence).await?,
        LeaseState::Active,
    );
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let retry = fixture.claim().await?;
    assert!(retry.resumed);
    let mut next = FakeProvider::new([Script::SlowText]);
    next.model.clone_from(&provider.model);
    let mut attempt = Box::pin(execute(&worker, &retry, &stop, &next));
    tokio::select! {
        () = &mut attempt => return Err("recovered worker skipped the uncommitted call".into()),
        () = next.started.notified() => {}
    }
    drop(attempt);
    let report = patina_store::costs::run_cost_report(&fixture.pool, run)
        .await?
        .ok_or("missing cost report")?;
    assert_eq!(report.calls.len(), 2);
    assert_ne!(report.calls[0].attempt_id, report.calls[1].attempt_id);
    assert_eq!(
        report.totals.unknown_usage_calls + report.totals.unknown_price_calls,
        1
    );
    assert!(report.totals.known_token_cost_usd.parse::<f64>()? > 0.0);
    Ok(())
}
