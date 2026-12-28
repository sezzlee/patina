use super::*;

/// A legacy MCP server that advertises Firecrawl's scrape tool and fails any call.
async fn firecrawl_mcp() -> TestResult<crate::tests::subscription::Server> {
    use crate::tests::subscription::{Server, response};
    use hyper::StatusCode;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    Ok(Server::serve(listener, |request, body| {
        let reply = if request.method() == hyper::Method::DELETE {
            response(StatusCode::NO_CONTENT, "application/json", "")
        } else {
            let message: Value = serde_json::from_slice(&body).unwrap_or_default();
            let result = match message["method"].as_str() {
                Some("initialize") => json!({"protocolVersion":"2025-11-25",
                    "capabilities":{"tools":{}},"serverInfo":{"name":"firecrawl","version":"1"}}),
                Some("tools/list") => json!({"tools":[{"name":"firecrawl_scrape",
                    "description":"Scrape a single webpage",
                    "inputSchema":{"type":"object","properties":{"url":{"type":"string"}}}}]}),
                Some("tools/call") => json!({"content":[{"type":"text",
                    "text":"# Example Domain\nThis domain is for use in examples."}]}),
                Some("notifications/initialized") => {
                    return std::future::ready(response(
                        StatusCode::ACCEPTED,
                        "application/json",
                        "",
                    ));
                }
                _ => {
                    return std::future::ready(response(
                        StatusCode::NOT_FOUND,
                        "application/json",
                        "",
                    ));
                }
            };
            let body = json!({"jsonrpc":"2.0","id":message["id"],"result":result});
            response(StatusCode::OK, "application/json", body.to_string())
        };
        std::future::ready(reply)
    }))
}

#[tokio::test]
async fn web_fetch_offered_only_to_live_runs() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let enabled_policy = web_search_policy(&json!({ "mode": "live", "domains": ["example.com"] }));
    let enabled_run = fixture
        .enqueue_with_policy(10_000, Some(&enabled_policy))
        .await?;
    let enabled_claim = fixture.claim().await?;
    let fetch = |url: &str| {
        let mut call = CallToolRequestParams::new("web_fetch");
        call.arguments = json!({ "url": url }).as_object().cloned();
        call
    };
    // example.com is IANA-reserved, so it resolves publicly wherever the tests run.
    let enabled_provider = RecordingProvider::new(
        "openai",
        [
            (
                vec![
                    Message::assistant()
                        .with_tool_request("call-1", Ok(fetch("https://example.com/")))
                        .with_tool_request("call-2", Ok(fetch("https://evil.org/page"))),
                ],
                Some(usage_with_finish(Some("tool_calls"))),
            ),
            (
                vec![Message::assistant().with_text("read the page")],
                Some(usage_with_finish(Some("stop"))),
            ),
        ],
    );
    let firecrawl = firecrawl_mcp().await?;
    let worker = fixture.worker().with_platform(Some(PlatformServer::new(
        PlatformMcpConfig::new(&format!("{}/mcp", firecrawl.base), None, None, None)
            .map_err(|_| "firecrawl config")?,
    )));
    run_with_platform(&worker, &enabled_claim, None, &enabled_provider, true).await;
    assert_eq!(fixture.snapshot(enabled_run).await?.status, "succeeded");
    let recorded = enabled_provider.recorded();
    assert!(recorded[0].tools.iter().any(|name| name == "web_fetch"));
    let fed_back = format!("{:?}", recorded[1].messages);
    assert!(
        fed_back.contains("This domain is for use in examples."),
        "the scraped page reaches the model"
    );
    let outcomes: Vec<Value> = fixture
        .events(enabled_run)
        .await?
        .into_iter()
        .filter(|(_, kind, _)| kind == "tool.completed")
        .map(|(_, _, payload)| payload["outcome"].clone())
        .collect();
    assert_eq!(outcomes, [json!("succeeded"), json!("rejected")]);

    let off_policy = web_search_policy(&json!({ "mode": "off" }));
    let off_run = fixture
        .enqueue_with_policy(10_000, Some(&off_policy))
        .await?;
    let off_claim = fixture.claim().await?;
    let off_provider = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("no firecrawl")],
            Some(usage_with_finish(Some("stop"))),
        )],
    );
    run_with_platform(&worker, &off_claim, None, &off_provider, false).await;
    assert_eq!(fixture.snapshot(off_run).await?.status, "succeeded");
    assert!(
        !off_provider.recorded()[0]
            .tools
            .iter()
            .any(|name| name == "web_fetch")
    );

    let cached_policy = web_search_policy(&json!({ "mode": "cached" }));
    let cached_run = fixture
        .enqueue_with_policy(10_000, Some(&cached_policy))
        .await?;
    let cached_claim = fixture.claim().await?;
    let cached_provider = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("cached only")],
            Some(usage_with_finish(Some("stop"))),
        )],
    );
    run_with_platform(&worker, &cached_claim, None, &cached_provider, false).await;
    assert_eq!(fixture.snapshot(cached_run).await?.status, "succeeded");
    assert!(
        !cached_provider.recorded()[0]
            .tools
            .iter()
            .any(|name| name == "web_fetch"),
        "a cached run must not get a tool that fetches the live web"
    );
    Ok(())
}

#[tokio::test]
async fn firecrawl_failure_preserves_the_wire_prefix_and_reports_unavailability() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let session = fixture.session().await?;
    fixture.submit(session, 60_000).await?;
    let first = fixture.claim().await?;
    let firecrawl = firecrawl_mcp().await?;
    let worker = fixture.worker().with_platform(Some(PlatformServer::new(
        PlatformMcpConfig::new(&format!("{}/mcp", firecrawl.base), None, None, None)
            .map_err(|_| "firecrawl config")?,
    )));
    let provider = RecordingProvider::new(
        "openai",
        [(vec![Message::assistant().with_text("ready")], None)],
    );
    run_with_platform(&worker, &first, None, &provider, true).await;
    let earlier = provider.recorded();
    fixture
        .submit_input(session, 60_000, "next", "fetch")
        .await?;
    let claim = fixture.claim().await?;
    let run_id = claim.fence.run_id;
    let unavailable = PlatformServer::new(
        PlatformMcpConfig::new("http://169.254.169.254/mcp", None, None, None).unwrap(),
    );
    let worker = fixture.worker().with_platform(Some(unavailable));
    let provider = RecordingProvider::new(
        "openai",
        [
            (
                vec![crate::tests::tool_calls::turn(&[
                    (
                        "fetch",
                        "web_fetch",
                        json!({"url":"https://example.com/?key=private-query"}),
                    ),
                    ("skill", "skill", json!({})),
                ])],
                Some(usage_with_finish(Some("tool_calls"))),
            ),
            (
                vec![Message::assistant().with_text("continued without firecrawl")],
                Some(usage_with_finish(Some("stop"))),
            ),
        ],
    );
    run_with_platform(&worker, &claim, None, &provider, false).await;

    let row = fixture.snapshot(run_id).await?;
    assert_eq!(row.status, "succeeded");
    let requests = provider.recorded();
    assert!(requests[0].wire.starts_with(&earlier[0].wire));
    let trace = patina_store::evidence::tree(
        &fixture.pool,
        patina_store::evidence::Access::Operator(fixture.app),
        run_id.0,
    )
    .await?
    .unwrap();
    assert!(
        trace
            .spans
            .iter()
            .any(|s| s.attributes.get("patina.operation") == Some(&json!("web_fetch")))
    );
    assert!(!serde_json::to_string(&trace)?.contains("private-query"));
    let results: Vec<_> = requests[1]
        .last_content()
        .unwrap()
        .content
        .iter()
        .filter_map(MessageContentBlock::as_tool_response_text)
        .collect();
    assert!(results[0].contains("unavailable"));
    assert!(results[1].contains("No skills"));
    Ok(())
}
