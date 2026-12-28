use super::*;

#[tokio::test]
async fn context_calibration_admits_tool_result_above_the_raw_local_budget() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let session = fixture.session().await?;
    fixture
        .submit_input(session, 60_000, "calibrated-tool", &"t".repeat(48_000))
        .await?;
    let claim = fixture.claim().await?;
    let catalog = bounded_catalog(false, 1_024);
    let tools = FakeTools::default();
    let mut provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[(
                "call",
                "test_tool",
                json!({"argument": "a".repeat(55_000)}),
            )])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    provider.input_tokens = Some(25_000);
    run_with_tools(
        &fixture,
        &claim,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &tools,
        Some(102_400),
    )
    .await;
    assert_events(&fixture, claim.fence.run_id, &["succeeded"]).await?;
    assert_eq!(tools.sent.lock().unwrap().len(), 1);
    let responses = provider.responses.lock().unwrap();
    assert!(responses[0][0].2.contains("private-model-"));
    Ok(())
}

#[tokio::test]
async fn context_overflow_clears_current_run_tool_results_before_retry() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(60_000).await?;
    let claim = fixture.claim().await?;
    let catalog = bounded_catalog(false, 10_000);
    let tools = FakeTools {
        output_bytes: Some(9_000),
        ..FakeTools::default()
    };
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[
                ("old-1", "test_tool", json!({"argument": "one"})),
                ("old-2", "test_tool", json!({"argument": "two"})),
            ])),
            Ok(
                turn(&[("recent", "test_tool", json!({"argument": "three"}))])
                    .with_text("b".repeat(41_000)),
            ),
            Err(ProviderError::ContextLengthExceeded(
                "context rejected".into(),
            )),
            Ok(Message::assistant().with_text("recovered")),
            Ok(Message::assistant().with_text("continued")),
        ],
    );
    run_with_tools(
        &fixture,
        &claim,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &tools,
        Some(150_000),
    )
    .await;
    assert_events(&fixture, run, &["succeeded", "succeeded", "succeeded"]).await?;
    assert_eq!(
        fixture.snapshot(run).await?.result.unwrap()["text"],
        "recovered"
    );
    let events = fixture.events(run).await?;
    let compacted: Vec<_> = events
        .iter()
        .filter(|(_, kind, _)| kind == "context.compacted")
        .collect();
    assert_eq!(compacted.len(), 1);
    let (_, _, payload) = compacted[0];
    assert_eq!(payload["phase"], "overflow");
    assert_eq!(payload["strategy"], "cleared");
    assert_eq!(payload["toolResultsCleared"], 2);
    assert_eq!(
        provider.responses.lock().unwrap().last().unwrap()[0].2,
        "x".repeat(9_000)
    );
    fixture
        .submit_input(claim.session_id, 60_000, "next", "continue")
        .await?;
    let next = fixture.claim().await?;
    run_with_tools(
        &fixture,
        &next,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &tools,
        Some(150_000),
    )
    .await;
    let original: String = query_scalar("SELECT jsonb_agg(item ORDER BY seq)::text FROM session_history_item WHERE application_id=$1 AND session_id=$2 AND run_id=$3")
        .bind(fixture.app.0).bind(claim.session_id.0).bind(run.0).fetch_one(&fixture.pool).await?;
    assert_eq!(original.matches(&"x".repeat(9_000)).count(), 3);
    let prompts = provider.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 5);
    assert!(!prompts[3].wire.starts_with(&prompts[2].wire));
    assert!(
        prompts[4].wire.starts_with(&prompts[3].wire),
        "cleared results returned after commit"
    );
    Ok(())
}

#[tokio::test]
async fn pressure_clears_prior_turn_results_once_even_when_the_tail_moves() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let session = fixture.session().await?;
    let catalog = bounded_catalog(false, 16_000);
    let tools = FakeTools {
        output_bytes: Some(12_000),
        ..FakeTools::default()
    };
    let provider = ProviderScript {
        name: "anthropic",
        ..ProviderScript::new(
            &catalog,
            [
                Ok(turn(&[
                    ("one", "test_tool", json!({"argument": "one"})),
                    ("two", "test_tool", json!({"argument": "two"})),
                ])),
                Ok(Message::assistant().with_text("stored")),
                Ok(Message::assistant().with_text("cleared")),
                Ok(Message::assistant().with_text("continued")),
            ],
        )
    };
    for (key, prompt, limit) in [
        ("first", "start".to_owned(), 200_000),
        ("pressure", "b".repeat(44_000), 90_000),
        ("next", "continue".to_owned(), 200_000),
    ] {
        fixture.submit_input(session, 60_000, key, &prompt).await?;
        let run = fixture.claim().await?;
        run_with_tools(
            &fixture,
            &run,
            &CancellationToken::new(),
            &provider,
            &catalog,
            &tools,
            Some(limit),
        )
        .await;
        assert_eq!(
            fixture.snapshot(run.fence.run_id).await?.status,
            "succeeded"
        );
        let events = fixture.events(run.fence.run_id).await?;
        assert_eq!(
            events
                .iter()
                .filter(
                    |(_, kind, body)| kind == "context.compacted" && body["strategy"] == "cleared"
                )
                .count(),
            usize::from(key == "pressure")
        );
    }
    let prompts = provider.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 4);
    assert!(!prompts[2].wire.starts_with(&prompts[1].wire));
    assert!(prompts[3].wire.starts_with(&prompts[2].wire));
    Ok(())
}
