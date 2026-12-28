use super::*;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Compare both credential modes against one recording server"
)]
async fn worker_sends_secret_headers_and_none_sends_no_authorization() -> TestResult {
    use super::subscription::{Server, response};
    use hyper::StatusCode;
    use patina_store::gateway::external::{
        self, NewExternalServer, SecretHeadersWrite, ServerWrite,
    };
    use patina_tools::mcp::SecretHeader;
    use std::sync::{Arc, Mutex};

    type Seen = Arc<Mutex<Vec<Vec<(String, String)>>>>;
    let seen_headers: Seen = Arc::new(Mutex::new(Vec::new()));
    let secret_value = "worker-secret-header-value-98765";

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let seen = Arc::clone(&seen_headers);
    let _server = Server::serve(listener, move |request, body| {
        let seen = Arc::clone(&seen);
        async move {
            seen.lock().unwrap().push(
                request
                    .headers()
                    .iter()
                    .filter_map(|(k, v)| {
                        Some((k.as_str().to_ascii_lowercase(), v.to_str().ok()?.to_owned()))
                    })
                    .collect(),
            );
            let message: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let id = message["id"].clone();
            let result = match message["method"].as_str() {
                Some("server/discover") => {
                    return response(
                        StatusCode::OK,
                        "application/json",
                        json!({"jsonrpc":"2.0","id":id,
                            "error":{"code":-32601,"message":"legacy"}})
                        .to_string(),
                    );
                }
                Some("initialize") => json!({
                    "protocolVersion": "2025-11-25",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "mock", "version": "1.0"}
                }),
                Some("tools/call") => {
                    json!({"content": [{"type": "text", "text": "ok-result"}]})
                }
                _ => return response(StatusCode::ACCEPTED, "application/json", ""),
            };
            response(
                StatusCode::OK,
                "application/json",
                json!({"jsonrpc":"2.0","id":id,"result":result}).to_string(),
            )
        }
    });
    let url = format!("https://mock-secret-{}.example/mcp", addr.port());
    TASK_SERVERS
        .lock()
        .unwrap()
        .insert(url.clone(), format!("http://{addr}/mcp"));

    let fixture = Fixture::new(None).await?;
    let ServerWrite::Saved(server) = external::create_server(
        &fixture.pool,
        fixture.app,
        NewExternalServer {
            name: "docs".to_owned(),
            url: url.clone(),
            enabled: None,
            auth_modes: Some(vec![McpAuthMode::None]),
            tool_ceiling: None,
            max_concurrent_calls: None,
            allow_writes: None,
        },
    )
    .await?
    else {
        return Err("expected server creation".into());
    };
    let SecretHeadersWrite::Saved(_) = external::put_secret_headers(
        &fixture.pool,
        fixture.app,
        server.id,
        &[SecretHeader {
            name: "X-API-Key".to_owned(),
            value: Zeroizing::new(secret_value.to_owned()),
        }],
    )
    .await?
    else {
        return Err("expected secret headers save".into());
    };

    // 1. application_secret sends the stored header on every request.
    let session = fixture.session().await?;
    let input = json!({"kind": "text", "text": "go"});
    let admission = |key: &'static str| RunAdmission {
        application_id: fixture.app,
        session_id: session,
        idempotency_key: key,
        request_digest: &[9; 32],
        include_receipt: true,
        input: &input,
        instructions: None,
        output_schema: None,
        deadline_ms: Some(60_000),
        max_output_tokens: 128,
        model: None,
        weight: 1,
        unsupported_limit: None,
        options: patina_store::runs::RunOptions::default(),
    };
    let selection = [McpServerSelection {
        server_id: server.id,
        auth_mode: McpAuthMode::ApplicationSecret,
        bearer: None,
        connection_id: None,
        tools: McpToolSelection::All,
        resources: Vec::new(),
        prompt: None,
    }];
    assert!(matches!(
        accept_run_with_tools(
            &fixture.pool,
            &admission("secret-mode"),
            RequestedTools {
                mcp_servers: &selection,
                ..Default::default()
            },
        )
        .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let claim = fixture.claim().await?;
    let live = external::live_servers(&fixture.pool, claim.fence, Some(server.id))
        .await?
        .pop()
        .ok_or("live server")?;
    let external = ExternalTools::fixture(&fixture.pool, claim.fence, server.id, "mcp_docs_search")
        .with_connector(&live, task_fixture);
    let cancel = CancellationToken::new();
    let context = DispatchContext::new(&cancel);
    let ok = external
        .dispatch("mcp_docs_search", &json!({}), &context, None)
        .await;
    assert!(matches!(ok, DispatchOutcome::Succeeded(_)));
    let recorded = seen_headers.lock().unwrap().clone();
    assert!(!recorded.is_empty());
    assert!(recorded.iter().all(|req| {
        req.iter()
            .any(|(k, v)| k == "x-api-key" && v == secret_value)
    }));

    finish_run(&fixture.pool, claim.fence, Finished::Cancelled).await?;

    // 2. none mode sends no Authorization header and no X-API-Key header.
    seen_headers.lock().unwrap().clear();
    let none_selection = [McpServerSelection {
        server_id: server.id,
        auth_mode: McpAuthMode::None,
        bearer: None,
        connection_id: None,
        tools: McpToolSelection::All,
        resources: Vec::new(),
        prompt: None,
    }];
    assert!(matches!(
        accept_run_with_tools(
            &fixture.pool,
            &admission("none-mode"),
            RequestedTools {
                mcp_servers: &none_selection,
                ..Default::default()
            },
        )
        .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let claim = fixture.claim().await?;
    let live = external::live_servers(&fixture.pool, claim.fence, Some(server.id))
        .await?
        .pop()
        .ok_or("live server")?;
    let external = ExternalTools::fixture(&fixture.pool, claim.fence, server.id, "mcp_docs_search")
        .with_connector(&live, task_fixture);
    let context = DispatchContext::new(&cancel);
    let ok = external
        .dispatch("mcp_docs_search", &json!({}), &context, None)
        .await;
    assert!(matches!(ok, DispatchOutcome::Succeeded(_)));
    let recorded = seen_headers.lock().unwrap().clone();
    assert!(!recorded.is_empty());
    assert!(recorded.iter().all(|req| {
        !req.iter()
            .any(|(k, _)| k == "authorization" || k == "x-api-key")
    }));

    Ok(())
}

#[tokio::test]
async fn provider_tools_stay_byte_identical_across_mcp_auth_modes() -> TestResult {
    use patina_store::gateway::external::{LiveCredential, LiveExternalServer, RunContent};
    use patina_tools::mcp::SecretHeader;

    let pool = PgPool::connect_lazy_with(sqlx::postgres::PgConnectOptions::default());
    let server_id = Uuid::now_v7();
    let run = patina_store::execution::RunFence {
        application_id: patina_contracts::ApplicationId(Uuid::now_v7()),
        run_id: patina_contracts::RunId(Uuid::now_v7()),
        fence: 1,
    };

    let credentials = [
        LiveCredential::None,
        LiveCredential::Bearer {
            token: Zeroizing::new("caller-token".into()),
            expires_at: None,
        },
        LiveCredential::Connection(Uuid::now_v7()),
        LiveCredential::SecretHeaders {
            generation: 1,
            headers: vec![SecretHeader {
                name: "X-API-Key".into(),
                value: Zeroizing::new("secret-key".into()),
            }],
        },
    ];

    let mut baselines: Vec<Vec<u8>> = Vec::new();
    for credential in credentials {
        let live = LiveExternalServer {
            server_id,
            name: "docs".into(),
            url: "https://mcp.example/mcp".into(),
            credential,
            tool_ceiling: patina_store::gateway::catalog::Ceiling::All,
            tool_policy: McpToolSelection::All,
            max_concurrent_calls: 2,
            content: RunContent::default(),
            writes: false,
            blocked: Vec::new(),
            asks: false,
            connected: true,
            grant_generation: None,
        };
        let external = ExternalTools::fixture(&pool, run, server_id, "mcp_docs_search")
            .with_connector(&live, task_fixture);
        let catalog = external
            .catalog()
            .map_err(|_| "invalid catalog")?
            .with_discovery(true)?;
        baselines.push(serde_json::to_vec(&catalog.provider_tools())?);
    }

    for bytes in &baselines[1..] {
        assert_eq!(
            bytes, &baselines[0],
            "provider tool prefix must stay byte-identical across MCP auth modes"
        );
    }
    let tools: Vec<Value> = serde_json::from_slice(&baselines[0])?;
    let names: Vec<&str> = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert_eq!(names, vec!["call_tool", "search_tools"]);
    Ok(())
}
