use super::*;

#[tokio::test]
async fn gateway_pins_connection_and_never_follows_redirects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = Router::new()
        .route("/mcp", post(|| async { Redirect::temporary("/leaked") }))
        .route("/leaked", post(|| async { StatusCode::UNAUTHORIZED }));
    let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
    let url = Url::parse(&format!("http://gateway.invalid:{}/mcp", address.port())).unwrap();
    let client = client_builder()
        .resolve_to_addrs("gateway.invalid", &[address])
        .build()
        .unwrap();
    let mut session = Session::new(
        Endpoint::ApplicationGateway,
        client,
        url.clone(),
        TOKEN,
        crate::mcp::DISCOVERY_BYTES,
    )
    .unwrap();
    assert!(matches!(
        session.initialize().await,
        Err(GatewayError::Transport)
    ));
    assert!(matches!(
        Session::connect(Endpoint::ApplicationGateway, url.as_str(), TOKEN, 1024).await,
        Err(GatewayError::Transport)
    ));
    server.abort();
}

#[tokio::test]
async fn gateway_rejects_repeated_pages_and_parses_retry_after() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let service = Router::new()
        .route(
            "/mcp",
            post(|Json(request): Json<Value>| async move {
                let result = match request["method"].as_str() {
                    Some("initialize") => {
                        json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},
                    "serverInfo":{"name":"test","version":"1"}})
                    }
                    Some("notifications/initialized") => {
                        return StatusCode::ACCEPTED.into_response();
                    }
                    _ => json!({"tools":[],"nextCursor":"loop"}),
                };
                Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result})).into_response()
            }),
        )
        .route(
            "/delta",
            post(|| async { (StatusCode::TOO_MANY_REQUESTS, [(RETRY_AFTER, "2")]) }),
        )
        .route(
            "/date",
            post(|| async {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [(
                        RETRY_AFTER,
                        httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(30)),
                    )],
                )
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
    let connect = |path| {
        Session::new(
            Endpoint::ApplicationGateway,
            client_builder().build().unwrap(),
            Url::parse(&format!("{url}/{path}")).unwrap(),
            TOKEN,
            crate::mcp::DISCOVERY_BYTES,
        )
        .unwrap()
    };
    let mut session = connect("mcp");
    session.initialize().await.unwrap();
    assert!(matches!(
        session.discover("test").await,
        Err(GatewayError::Protocol)
    ));
    assert!(
        matches!(connect("delta").initialize().await, Err(GatewayError::RateLimited(Some(delay))) if delay == Duration::from_secs(2))
    );
    assert!(
        matches!(connect("date").initialize().await, Err(GatewayError::RateLimited(Some(delay))) if delay > Duration::from_secs(20))
    );
    server.abort();
}

#[tokio::test]
#[ignore = "requires a local server-everything@2025.12.18 Streamable HTTP server"]
async fn gateway_reference_everything_transport() {
    let url = std::env::var("MCP_EVERYTHING_TEST_URL").unwrap();
    let url = Url::parse(&url).unwrap();
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut session = Session::new(
            Endpoint::ApplicationGateway,
            client_builder().build().unwrap(),
            url,
            TOKEN,
            crate::mcp::DISCOVERY_BYTES,
        )
        .unwrap();
        session.initialize().await.unwrap();
        let tools = session.discover("everything").await.unwrap();
        assert!(tools.iter().any(|(name, _)| name == "echo"));
        let result = session
            .call(
                "echo",
                &json!({"message":"reference-tool-test"}),
                json!({}),
                None,
                1024,
            )
            .await
            .unwrap();
        assert!(result.contains("reference-tool-test"));
        session.close().await.unwrap();
    })
    .await
    .unwrap();
}
