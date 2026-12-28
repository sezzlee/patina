use super::*;

#[tokio::test]
async fn next_run_omits_only_the_rejected_tool_round_and_keeps_results_on_server_error()
-> TestResult {
    use hyper::StatusCode;
    let http = |status, source| ProviderError::Http {
        status,
        source: Box::new(source),
        error_type: None,
        error_code: None,
        message: None,
    };
    let omitted = "Result omitted: the provider rejected the request that contained it.";
    for (error, expected) in [
        (
            http(
                StatusCode::BAD_REQUEST,
                ProviderError::RequestFailed(String::new()),
            ),
            omitted,
        ),
        (ProviderError::ContextLengthExceeded(String::new()), omitted),
        (
            http(
                StatusCode::SERVICE_UNAVAILABLE,
                ProviderError::ServerError(String::new()),
            ),
            "progress 2",
        ),
    ] {
        let f = sandbox_fixture("on_demand").await?;
        let run = f.enqueue(60_000).await?;
        let claim = f.claim().await?;
        let catalog = named_catalog(patina_tools::box_tools::WRITE, true, 64, 25);
        let tools = FakeTools {
            progressing: true,
            ..FakeTools::default()
        };
        let stop = CancellationToken::new();
        let provider = ProviderScript::new(
            &catalog,
            [
                Ok(turn(&[(
                    "accepted",
                    patina_tools::box_tools::WRITE,
                    json!({"argument":"first"}),
                )])),
                Ok(turn(&[(
                    "latest",
                    patina_tools::box_tools::WRITE,
                    json!({"argument":"second"}),
                )])),
                Err(error.clone()),
                Err(error),
            ],
        );
        run_with_tools(&f, &claim, &stop, &provider, &catalog, &tools, None).await;
        assert_eq!(f.snapshot(run).await?.status, "failed");
        assert_eq!(
            provider.responses.into_inner().unwrap()[1][0].2,
            "progress 2"
        );
        assert!(matches!(
            f.submit_input(claim.session_id, 60_000, "next", "continue")
                .await?,
            AcceptRunOutcome::Accepted(_)
        ));
        let next = f.claim().await?;
        let follow = ProviderScript::new(&catalog, [Ok(Message::assistant().with_text("done"))]);
        run_with_tools(&f, &next, &stop, &follow, &catalog, &tools, None).await;
        assert_eq!(f.snapshot(next.fence.run_id).await?.status, "succeeded");
        let prompts = follow.prompts.into_inner().unwrap();
        let wire = std::str::from_utf8(&prompts[0].wire)?;
        assert!(wire.contains("progress 1"));
        assert_eq!(wire.matches(r#""call_id":"latest""#).count(), 2);
        assert_eq!(wire.contains("progress 2"), expected != omitted);
        assert_eq!(wire.contains(omitted), expected == omitted);
        assert!(wire.contains("This turn ended without an answer: the run failed."));
        assert_eq!(
            follow.responses.into_inner().unwrap()[0],
            [("latest".into(), expected == omitted, expected.into())]
        );
        assert_eq!(*tools.sent.lock().unwrap(), ["first", "second"]);
    }
    Ok(())
}

#[tokio::test]
async fn cancel_during_a_batch_replays_received_unknown_and_unstarted_results() -> TestResult {
    let f = Fixture::new(None).await?;
    let run = f.enqueue(60_000).await?;
    let claim = f.claim().await?;
    let catalog = catalog(false);
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[
                ("a", "test_tool", json!({"argument":"first"})),
                ("b", "test_tool", json!({"argument":"second"})),
                ("c", "test_tool", json!({"argument":"last"})),
            ])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    let tools = CancelDuringCall(&f, run);
    let stop = CancellationToken::new();
    run_with_tools(&f, &claim, &stop, &provider, &catalog, &tools, None).await;
    assert_eq!(f.snapshot(run).await?.status, "cancelled");
    assert!(matches!(
        f.submit_input(claim.session_id, 60_000, "next", "continue")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let next = f.claim().await?;
    run_with_tools(&f, &next, &stop, &provider, &catalog, &tools, None).await;
    assert_eq!(f.snapshot(next.fence.run_id).await?.status, "succeeded");
    assert_eq!(
        provider.responses.into_inner().unwrap(),
        vec![vec![
            ("a".into(), false, "known".into()),
            (
                "b".into(),
                true,
                "Outcome unknown: the run ended while this call was in progress.".into()
            ),
            (
                "c".into(),
                true,
                "Not run: the run was cancelled before this call started.".into()
            ),
        ]]
    );
    let prompts = provider.prompts.into_inner().unwrap();
    let wire = std::str::from_utf8(&prompts[1].wire)?;
    assert!(wire.contains("This turn ended without an answer: the run was cancelled."));
    Ok(())
}
