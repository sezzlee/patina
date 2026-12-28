use super::*;

#[tokio::test]
async fn tool_catalog_serial_calls_bind_exact_ids_and_reject_without_dispatch() -> TestResult {
    let fixture = Fixture::new(None).await?;
    // Seven tool calls and three model turns against a remote test database take about
    // eleven seconds, so a ten second deadline fails on network jitter alone.
    let run = fixture.enqueue(30_000).await?;
    let claim = fixture.claim().await?;
    let catalog = catalog(false);
    let tools = FakeTools::default();
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[
                ("provider/first", "test_tool", json!({"argument":"first"})),
                ("provider:second", "test_tool", json!({"argument":"second"})),
                ("invalid-name", "BadName", json!({})),
                ("unknown", "unregistered", json!({})),
                ("invalid-input", "test_tool", json!({"argument":42})),
                ("denied", "test_tool", json!({"argument":"denied"})),
            ])),
            Ok(turn(&[(
                "provider/first",
                "test_tool",
                json!({"argument":"again"}),
            )])),
            Err(ProviderError::RateLimitExceeded {
                retry_delay: None,
                details: "retry the same inputs".into(),
            }),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    run_with_tools(
        &fixture,
        &claim,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &tools,
        None,
    )
    .await;
    assert_eq!(*tools.sent.lock().unwrap(), ["first", "second"]);
    let responses = provider.responses.lock().unwrap().clone();
    assert_eq!(responses.len(), 3);
    let actual: Vec<_> = responses[0]
        .iter()
        .map(|(id, error, _)| (id.as_str(), *error))
        .collect();
    assert_eq!(
        actual,
        [
            ("provider/first", false),
            ("provider:second", false),
            ("invalid-name", true),
            ("unknown", true),
            ("invalid-input", true),
            ("denied", true),
        ]
    );
    assert!(responses[0][0].2.contains("private-model-"));
    assert!(responses[0][0].2.contains("[truncated]"));
    assert_eq!(responses[1], responses[2]);
    assert_eq!(responses[1][0].0, "provider/first");
    assert!(responses[1][0].1);
    assert!(responses[1][0].2.contains("Duplicate"));
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    assert_events(
        &fixture,
        run,
        &[
            "succeeded",
            "succeeded",
            "rejected",
            "rejected",
            "rejected",
            "rejected",
            "rejected",
        ],
    )
    .await
}

#[tokio::test]
async fn tool_catalog_rejects_results_that_cannot_fit() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    let catalog = bounded_catalog(true, 1024);
    let tools = FakeTools::default();
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[(
                "mutation",
                "test_tool",
                json!({"argument":"call"}),
            )])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    run_with_tools(
        &fixture,
        &claim,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &tools,
        Some(4096),
    )
    .await;
    assert!(tools.sent.lock().unwrap().is_empty());
    assert_events(&fixture, run, &["rejected"]).await?;
    Ok(())
}

#[tokio::test]
async fn tool_catalog_cancelled_or_expired_call_completes_uncertain() -> TestResult {
    for expire in [false, true] {
        let fixture = sandbox_fixture("on_demand").await?;
        let run = fixture.enqueue(60_000).await?;
        let claim = fixture.claim().await?;
        let stop = CancellationToken::new();
        let catalog = named_catalog("write", true, 64, 25);
        let tools = FakeTools {
            stop: (!expire).then(|| stop.clone()),
            expire: expire.then(|| (fixture.pool.clone(), claim.fence)),
            ..FakeTools::default()
        };
        let provider = ProviderScript::new(
            &catalog,
            [Ok(turn(&[
                ("initial", "write", json!({"argument":"first"})),
                ("must-not-run", "write", json!({"argument":"second"})),
            ]))],
        );
        run_with_tools(&fixture, &claim, &stop, &provider, &catalog, &tools, None).await;
        let recovered = recover_expired_runs(&fixture.pool, Some(fixture.app)).await?;
        assert!(recovered <= 1);
        assert_eq!(fixture.snapshot(run).await?.status, "needs_attention");
        assert_eq!(*tools.sent.lock().unwrap(), ["first"]);
        assert_events(&fixture, run, &["uncertain"]).await?;
    }
    Ok(())
}
