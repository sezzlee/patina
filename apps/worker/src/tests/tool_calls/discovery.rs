use super::*;

#[tokio::test]
async fn denied_gateway_tool_leaves_search_pages_and_sample_unchanged() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let policy = configure_gateway(&fixture, "https://fixture.example/mcp").await?;
    // Counting the denied tool in document frequency would make "view" rarer than "list".
    let tools = ["List-Records", "View-Record", "List"].map(|name| {
        (
            name.to_owned(),
            json!({"description":"Fixture operation","inputSchema":{"type":"object"},
            "outputSchema":null,"readOnly":true}),
        )
    });
    let mut pages = Vec::new();
    for count in [2, 3] {
        discover(&fixture, &tools[..count]).await?;
        let session = fixture.session_with_policy(Some(&policy)).await?;
        let claim = claim_gateway_session(&fixture, session).await?;
        let gateway = crate::gateway::Gateways::default()
            .prepare(&fixture.pool, claim.fence, None)
            .await
            .map_err(|_| "gateway preparation failed")?
            .ok_or("missing gateway")?;
        let catalog = gateway
            .catalog()
            .map_err(|_| "gateway catalog failed")?
            .with_discovery(true)?;
        assert_eq!(catalog.deferred().count(), count);
        if count == 3 {
            query("UPDATE mcp_tool_policy SET enabled=false WHERE application_id=$1 AND original_name='List'")
                .bind(fixture.app.0).execute(&fixture.pool).await?;
        }
        let provider = ProviderScript::new(
            &catalog,
            [
                Ok(turn(&[
                    ("rank", "search_tools", json!({"query":"list view"})),
                    (
                        "page",
                        "search_tools",
                        json!({"query":"list view","limit":1}),
                    ),
                    ("miss", "search_tools", json!({"query":"absent"})),
                ])),
                Ok(Message::assistant().with_text("done")),
            ],
        );
        run_with_tools(
            &fixture,
            &claim,
            &CancellationToken::new(),
            &provider,
            &catalog,
            &FakeTools::default(),
            None,
        )
        .await;
        pages.push(
            provider
                .responses
                .into_inner()
                .unwrap()
                .pop()
                .ok_or("missing search results")?,
        );
    }
    assert_eq!(pages[0], pages[1]);
    let results = &pages[0];
    assert_eq!(results.len(), 3);
    let ranked: Value = serde_json::from_str(&results[0].2)?;
    assert_eq!(ranked["tools"][0]["name"], "List-Records");
    assert_eq!(ranked["tools"][1]["name"], "View-Record");
    let page: Value = serde_json::from_str(&results[1].2)?;
    assert!(page["next_cursor"].is_string());
    let miss: Value = serde_json::from_str(&results[2].2)?;
    assert_eq!(
        miss["available_sample"],
        json!({"fixture":["List-Records","View-Record"]})
    );
    Ok(())
}

#[tokio::test]
async fn invalid_mcp_calls_never_reach_dispatch() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let claim = enqueue_gateway_write(&fixture, "https://fixture.example/mcp").await?;
    let name = pin_gateway_tool(&fixture, &claim, Effect::Write).await?;
    let gateway = crate::gateway::Gateways::default()
        .prepare(
            &fixture.pool,
            claim.fence,
            tokio::time::Instant::now() + Duration::from_secs(10),
        )
        .await
        .map_err(|_| "gateway preparation failed")?
        .ok_or("missing gateway")?;
    let catalog = gateway
        .catalog()
        .map_err(|_| "gateway catalog failed")?
        .with_discovery(true)?;
    let reference = &catalog.get(name).unwrap().remote().unwrap().reference;
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[
                (
                    "forged",
                    "call_tool",
                    json!({"ref":"0".repeat(64),"arguments_json":"{}"}),
                ),
                (
                    "malformed",
                    "call_tool",
                    json!({"ref":reference,"arguments_json":"{"}),
                ),
                (
                    "array",
                    "call_tool",
                    json!({"ref":reference,"arguments_json":"[]"}),
                ),
                (
                    "schema",
                    "call_tool",
                    json!({"ref":reference,"arguments_json":r#"{"extra":true}"#}),
                ),
                ("direct", name, json!({})),
            ])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    let tools = FakeTools::default();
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
    let responses = provider.responses.lock().unwrap();
    assert_eq!(responses[0].len(), 5);
    assert!(responses[0].iter().all(|(_, error, _)| *error));
    assert_eq!(responses[0][1].2, "Invalid tool input.");
    Ok(())
}
