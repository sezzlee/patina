use super::*;

#[tokio::test]
async fn success_writes_ordered_events_and_usage() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Text]),
    )
    .await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(
        row.result,
        Some(json!({"kind":"text","text":"final answer"}))
    );
    assert_eq!((row.input_tokens, row.output_tokens), (Some(11), Some(3)));
    let events = fixture.events(run).await?;
    assert_eq!(
        events.iter().map(|event| event.0).collect::<Vec<_>>(),
        (1..=8).collect::<Vec<_>>()
    );
    assert_eq!(
        events
            .iter()
            .map(|event| event.1.as_str())
            .collect::<Vec<_>>(),
        [
            "status.changed",
            "run.started",
            "spend.updated",
            "usage.reported",
            "text.started",
            "text.delta",
            "text.completed",
            "run.succeeded",
        ]
    );
    assert_eq!(
        events[5].2,
        json!({"partId":events[4].2["partId"],"delta":"final answer"})
    );
    assert_eq!(events[4].2, events[6].2);
    assert!(events[4].2["partId"].is_string());
    let attempt_ended: bool = query_scalar(
        "SELECT a.ended_at IS NOT NULL FROM attempt a JOIN run r ON r.id = a.run_id
         WHERE r.application_id = $1 AND r.id = $2 AND a.fence = r.fence",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(attempt_ended);
    Ok(())
}

#[tokio::test]
async fn tool_call_feeds_error_back_and_loop_can_finish() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    let provider = FakeProvider::new([Script::Tool, Script::Text]);
    execute(
        &fixture.worker(),
        &claimed,
        &CancellationToken::new(),
        &provider,
    )
    .await;
    assert!(provider.saw_tool_error.load(Ordering::SeqCst));
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!((row.input_tokens, row.output_tokens), (Some(22), Some(6)));
    assert_eq!(
        row.result,
        Some(json!({"kind":"text","text":"final answer"}))
    );
    let events = fixture.events(run).await?;
    streamed_text::assert_parts(&events, &["I'll check.", "final answer"]);
    Ok(())
}

#[tokio::test]
async fn provider_error_is_sanitized_and_unreported_usage_is_null() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Error]),
    )
    .await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
    assert!(
        !fixture
            .events(run)
            .await?
            .last()
            .unwrap()
            .2
            .to_string()
            .contains("private error")
    );

    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Unreported]),
    )
    .await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!((row.input_tokens, row.output_tokens), (None, None));
    Ok(())
}

#[tokio::test]
async fn output_schema_mismatch_records_provider_error_and_reason() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let mismatch = "The final answer did not match the output schema.";
    let run = fixture.enqueue(10_000).await?;
    query(
        "UPDATE run SET output_schema = '{\"type\":\"object\"}'
               WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Text]),
    )
    .await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
    let events = fixture.events(run).await?;
    assert_eq!(
        events.last().ok_or("missing terminal event")?.1,
        "run.failed"
    );
    streamed_text::assert_parts(&events, &["final answer"]);
    assert_eq!(
        events.last().ok_or("missing terminal event")?.2["failure"],
        json!({"code":"provider_error", "reason":"output_schema_mismatch", "message":mismatch})
    );
    let failure: (String, String) = query_as(
        "SELECT failure_message, failure_reason FROM run WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(failure, (mismatch.into(), "output_schema_mismatch".into()));
    Ok(())
}
