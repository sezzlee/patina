use super::*;

#[tokio::test]
async fn long_profiles_allow_progressing_tool_polls_past_eight_requests() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(120_000).await?;
    let claim = fixture.claim().await?;
    let catalog = catalog(false);
    let tools = FakeTools {
        progressing: true,
        ..FakeTools::default()
    };
    let provider = ProviderScript::new(
        &catalog,
        (1..=10)
            .map(|step| {
                Ok(turn(&[(
                    &format!("poll-{step}"),
                    "test_tool",
                    json!({"argument":"poll"}),
                )]))
            })
            .chain([Ok(Message::assistant().with_text("Poll finished."))]),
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
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    assert_eq!(tools.sent.lock().unwrap().len(), 10);
    let events = fixture.events(run).await?;
    let anomalies: Vec<_> = events
        .iter()
        .filter(|(_, kind, _)| kind == "anomaly.detected")
        .collect();
    assert_eq!(anomalies.len(), 1);
    assert_eq!(
        anomalies[0].2,
        json!({"kind":"repeated_request","action":"report","step":3})
    );
    let saved = patina_store::runs::find_run(&fixture.pool, fixture.scope(), run)
        .await?
        .ok_or("missing run")?;
    assert_eq!(
        json!(saved.anomalies.0),
        json!([{
            "kind":"repeated_request","action":"report","firstSeq":anomalies[0].0,"count":8,"lastStep":10
        }])
    );
    assert!(
        provider
            .control_requests
            .lock()
            .unwrap()
            .iter()
            .all(|request| !request.contains("identical results"))
    );
    Ok(())
}

#[tokio::test]
async fn long_profiles_warn_once_and_stop_without_a_summary() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(120_000).await?;
    let claim = fixture.claim().await?;
    let catalog = catalog(false);
    let tools = FakeTools::default();
    let provider = ProviderScript::new(
        &catalog,
        (1..=5).map(|step| {
            Ok(turn(&[(
                &format!("poll-{step}"),
                "test_tool",
                json!({"argument":"poll"}),
            )]))
        }),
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
    assert_eq!(tools.sent.lock().unwrap().len(), 5);
    let events = fixture.events(run).await?;
    let payload = &events.last().unwrap().2;
    assert_eq!(payload["failure"]["code"], "anomaly_detected");
    assert_eq!(events.last().unwrap().1, "run.failed");
    let detections: Vec<_> = events
        .iter()
        .filter(|(_, kind, body)| kind == "anomaly.detected" && body["kind"] == "unchanged_round")
        .map(|(_, _, body)| body.clone())
        .collect();
    assert_eq!(
        detections,
        [
            json!({"kind":"unchanged_round","action":"warn","step":3}),
            json!({"kind":"unchanged_round","action":"stop","step":5}),
        ]
    );
    serde_json::from_value::<patina_contracts::v1::RunFailure>(payload["failure"].clone())?;
    let requests = provider.control_requests.lock().unwrap();
    assert_eq!(requests.len(), 5);
    let prompts = provider.prompts.lock().unwrap();
    for pair in prompts.windows(2) {
        assert!(pair[1].wire.starts_with(&pair[0].wire));
        assert!(
            pair[1].messages.starts_with(&pair[0].messages),
            "repeating tools must preserve the full prompt prefix"
        );
    }
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.contains("identical results"))
            .count(),
        1
    );
    assert!(requests[3].contains("identical results"));

    Ok(())
}

#[tokio::test]
async fn long_profiles_retry_truncation_without_dispatching_incomplete_tools() -> TestResult {
    for second_truncation in [false, true] {
        let fixture = Fixture::new(None).await?;
        let run = fixture.enqueue(120_000).await?;
        let claim = fixture.claim().await?;
        let catalog = catalog(true);
        let tools = FakeTools::default();
        let mut interrupted = turn(&[("unfinished", "test_tool", json!({"argument":"mutation"}))]);
        interrupted.metadata.output_token_limit_reached = true;
        let reply = if second_truncation {
            interrupted.clone()
        } else {
            Message::assistant().with_text("Completed briefly.")
        };
        let provider = ProviderScript::new(&catalog, [Ok(interrupted), Ok(reply)]);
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
        assert!(tools.sent.lock().unwrap().is_empty());
        assert_eq!(
            fixture.snapshot(run).await?.status,
            if second_truncation {
                "failed"
            } else {
                "succeeded"
            }
        );
        if second_truncation {
            let events = fixture.events(run).await?;
            let failure = &events.last().unwrap().2["failure"];
            assert_eq!(failure["code"], "provider_error");
            assert_eq!(failure["reason"], "output_limit");
            serde_json::from_value::<patina_contracts::v1::RunFailure>(failure.clone())?;
        }
        let requests = provider.control_requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[1].contains("only recovery attempt"));
    }
    Ok(())
}

fn assert_warning_replayed(first_provider: &ProviderScript, provider: &ProviderScript) {
    let warning =
        { "The last 3 observations of the same tool request returned identical results." };
    {
        let before = first_provider.prompts.lock().unwrap();
        let after = provider.prompts.lock().unwrap();
        assert_eq!(before.last().unwrap().wire, after[0].wire);
        assert_eq!(before.last().unwrap().messages, after[0].messages);
    }
    assert_eq!(
        provider
            .control_requests
            .lock()
            .unwrap()
            .iter()
            .filter(|instructions| instructions.contains(warning))
            .count(),
        1,
    );
}

#[tokio::test]
async fn long_profiles_resume_the_warning_boundary_after_handover() -> TestResult {
    use patina_store::{execution::recover_expired_runs, test_support::claim_run};

    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(120_000).await?;
    let first = fixture.claim().await?;
    patina_store::execution::renew_lease(&fixture.pool, first.fence, 30_000).await?;
    let catalog = catalog(false);
    let stop = CancellationToken::new();
    let poll = |step| {
        Ok(turn(&[(
            &format!("poll-{step}"),
            "test_tool",
            json!({"argument":"poll"}),
        )]))
    };
    let first_provider = ProviderScript {
        handover_on_warning: Some(stop.clone()),
        ..ProviderScript::new(&catalog, (1_usize..=4).map(poll))
    };
    let tools = FakeTools::default();
    let worker = fixture.worker_with_grace(None, Duration::from_secs(10));
    let (provider, catalog_ref, tools_ref) = (&first_provider, &catalog, &tools);
    worker
        .supervise(&first, &stop, |agent| async move {
            agent
                .execute_with_tools(ModelSource::ApiKey(provider), catalog_ref, tools_ref)
                .await
        })
        .await;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let registration = fixture.registration(true).await?;
    let second = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(claim) = claim_run(
                &fixture.pool,
                &registration,
                Some(fixture.app),
                super::LEASE,
                super::QUEUE,
            )
            .await?
            {
                return Ok::<_, patina_store::StoreError>(claim);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    let dispatched = tools.sent.lock().unwrap().len();
    assert_eq!(
        dispatched, 3,
        "handover must occur before the fourth tool dispatch"
    );
    let provider = ProviderScript::new(&catalog, (dispatched + 1..=5).map(poll));
    run_with_tools(
        &fixture,
        &second,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &tools,
        None,
    )
    .await;
    let status = fixture.snapshot(run).await?.status;
    assert_eq!(status, "failed");
    assert_warning_replayed(&first_provider, &provider);
    let warned: i64 = query_scalar(
        "SELECT count(*) FROM run_control
        WHERE (application_id, run_id, kind) = ($1, $2, 'loop_warned')",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(warned, 1);
    let saved = patina_store::runs::find_run(&fixture.pool, fixture.scope(), run)
        .await?
        .ok_or("missing run")?;
    assert_eq!(json!(saved.anomalies.0)[0]["count"], 3);
    assert_eq!(json!(saved.anomalies.0)[1]["count"], 1);
    assert_eq!(tools.sent.lock().unwrap().len(), 5);
    Ok(())
}
