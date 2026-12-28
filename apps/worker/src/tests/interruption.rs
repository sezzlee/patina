use super::*;

async fn interrupted_chat(
    fixture: &Fixture,
    run: RunId,
) -> TestResult<std::collections::BTreeMap<String, Value>> {
    use patina_store::evidence::{Access, tree};
    let trace = tree(&fixture.pool, Access::Operator(fixture.app), run.0)
        .await?
        .unwrap();
    let mut chats = trace.spans.into_iter().filter(|span| span.name == "chat");
    let call = chats.next().unwrap().attributes;
    assert!(chats.next().is_none());
    assert_eq!(call["patina.stop_reason"], "interrupted");
    Ok(call)
}

#[tokio::test]
async fn running_cancel_stops_stream_and_finishes_cancelled() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(60_000).await?;
    let claimed = fixture.claim().await?;
    let provider = FakeProvider::new([Script::SlowText]);
    let worker = fixture.worker();
    let interrupt = CancellationToken::new();
    let cancel = async {
        timeout(DB_TIMEOUT, async {
            provider.started.notified().await;
            loop {
                if fixture
                    .events(run)
                    .await?
                    .iter()
                    .any(|event| event.1 == "text.delta")
                {
                    return Ok::<_, Box<dyn Error>>(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await??;
        request_run_cancel(&fixture.pool, fixture.scope(), run).await?;
        Ok::<_, Box<dyn Error>>(())
    };
    let ((), result) = tokio::join!(execute(&worker, &claimed, &interrupt, &provider), cancel);
    result?;
    assert!(provider.dropped.load(Ordering::SeqCst));
    assert_eq!(fixture.snapshot(run).await?.status, "cancelled");
    let call = interrupted_chat(&fixture, run).await?;
    assert_eq!(call["gen_ai.usage.input_tokens"], 17);
    assert!(call["patina.usage.estimated_input_tokens"].is_null());
    assert!(
        call["patina.usage.estimated_output_tokens"]
            .as_i64()
            .unwrap()
            > 0
    );
    assert_eq!(call["patina.usage.complete"], false);
    assert!(call["gen_ai.usage.output_tokens"].is_null());
    let history =
        patina_store::session_history::load_history(&fixture.pool, fixture.app, claimed.session_id)
            .await?
            .unwrap();
    assert!(history.items.is_empty());
    let events = fixture.events(run).await?;
    assert_eq!(
        events
            .iter()
            .map(|event| event.1.as_str())
            .collect::<Vec<_>>(),
        [
            "status.changed",
            "run.started",
            "text.started",
            "text.delta",
            "spend.updated",
            "usage.reported",
            "run.cancelled"
        ]
    );
    assert_eq!(
        events[3].2,
        json!({"partId":events[2].2["partId"],"delta":"working"})
    );
    Ok(())
}

#[tokio::test]
async fn deadline_stops_a_slow_stream() -> TestResult {
    let fixture = Fixture::new(None).await?;
    // Long enough for the model call to start before the deadline interrupts it.
    let run = fixture.enqueue(2_000).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Slow]),
    )
    .await;
    assert_eq!(
        fixture.snapshot(run).await?.failure_code.as_deref(),
        Some("resource_exhausted")
    );
    assert_eq!(
        fixture.events(run).await?.last().unwrap().2["failure"]["reason"],
        "execution"
    );
    let call = interrupted_chat(&fixture, run).await?;
    assert_eq!(call["patina.usage.complete"], false);
    assert!(call["gen_ai.usage.input_tokens"].is_null());
    assert!(
        call["patina.usage.estimated_input_tokens"]
            .as_i64()
            .unwrap()
            > 0
    );
    assert!(call["patina.usage.estimated_output_tokens"].is_null());
    assert!(call["gen_ai.usage.output_tokens"].is_null());
    Ok(())
}

#[tokio::test]
async fn shutdown_drain_hands_a_straggler_back_to_the_queue() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(60_000).await?;
    let claimed = fixture.claim().await?;
    let worker = fixture.worker();
    let interrupt = CancellationToken::new();
    let run_interrupt = interrupt.clone();
    let provider = Arc::new(FakeProvider::new([Script::Slow]));
    let run_provider = provider.clone();
    let mut runs = JoinSet::new();
    runs.spawn(async move { execute(&worker, &claimed, &run_interrupt, &run_provider).await });
    timeout(DB_TIMEOUT, provider.started.notified()).await?;
    drain_runs(
        &mut runs,
        Duration::from_millis(50),
        &interrupt,
        Duration::from_secs(2),
    )
    .await;
    assert!(provider.dropped.load(Ordering::SeqCst));
    assert_eq!(
        patina_store::execution::recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let handed_over = fixture.snapshot(run).await?;
    assert_eq!(
        (handed_over.status.as_str(), handed_over.failure_code),
        ("queued", None)
    );
    Ok(())
}
