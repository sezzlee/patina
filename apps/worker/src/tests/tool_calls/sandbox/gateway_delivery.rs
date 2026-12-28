use super::*;

#[tokio::test]
async fn gateway_delivery_records_only_measurements_in_fenced_events() -> TestResult {
    assert_gateway_delivery_events(true).await
}

#[tokio::test]
async fn gateway_delivery_boxless_run_records_an_explicit_limit_failure() -> TestResult {
    assert_gateway_delivery_events(false).await
}

async fn assert_gateway_delivery_events(boxed: bool) -> TestResult {
    let (fixture, claim) = if boxed {
        claim_box_tool_run("full").await?
    } else {
        let fixture = Fixture::new(None).await?;
        let _ = fixture.enqueue(10_000).await?;
        let claim = fixture.claim().await?;
        (fixture, claim)
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let (client, runner) = fake_box_tool_client_for(
        claim.fence,
        deadline,
        if boxed {
            vec!["deliver_result"]
        } else {
            vec![]
        },
        false,
    )
    .await?;
    let client = tokio::sync::Mutex::new(client);
    let tools = patina_worker::box_tools::BoxTools::new(&client, deadline);
    let catalog = tool_catalog(false, 2048, 128);
    let provider = ProviderScript::new(
        &catalog,
        vec![
            Ok(turn(&[(
                "large-gateway-call",
                "test_tool",
                json!({"argument":"orders"}),
            )])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    fixture
        .worker()
        .supervise(&claim, &CancellationToken::new(), |agent| {
            let provider = &provider;
            let catalog = &catalog;
            let tools = GatewayDelivery(boxed.then_some(&tools));
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), catalog, &tools)
                    .await
            }
        })
        .await;
    let events = fixture.events(claim.fence.run_id).await?;
    let (_, _, event) = events
        .iter()
        .find(|(_, kind, _)| kind == "tool.completed")
        .unwrap();
    let expected = if boxed { "succeeded" } else { "failed" };
    assert_eq!(event["outcome"], expected);
    let payload = event.to_string();
    assert!(!payload.contains("private-order"));
    assert!(!payload.contains("@results"));
    if boxed {
        assert!(payload.contains(&format!("{} bytes", gateway_result_fixture().len())));
    }
    let messages = {
        let responses = provider.responses.lock().unwrap();
        responses[0][0].2.clone()
    };
    if boxed {
        assert!(messages.contains("@results/"));
        assert!(messages.contains("private-order-first"));
    } else {
        assert!(messages.contains("2048-byte limit"));
        assert!(messages.contains("smaller page or narrower request"));
    }
    drop(client);
    runner.await?;
    Ok(())
}
