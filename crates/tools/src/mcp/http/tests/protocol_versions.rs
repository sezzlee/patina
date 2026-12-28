use super::*;

#[tokio::test]
async fn a_server_without_2026_07_28_falls_back_to_initialize() {
    let (url, seen, server) = recording_server().await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    session.close().await.unwrap();
    let seen = seen.lock().unwrap();
    let methods: Vec<_> = seen
        .iter()
        .filter(|(method, _, _)| method == Method::POST)
        .map(|(_, _, body)| serde_json::from_slice::<Value>(body).unwrap()["method"].clone())
        .collect();
    assert_eq!(
        methods,
        [
            json!("server/discover"),
            json!("initialize"),
            json!("notifications/initialized")
        ]
    );
    assert!(seen.iter().any(|(method, _, _)| method == Method::DELETE));
    server.abort();
}

async fn protocol_fixture(
    State(protocol): State<&'static str>,
    Json(message): Json<Value>,
) -> impl IntoResponse {
    let id = message["id"].clone();
    match message["method"].as_str() {
        Some("server/discover") => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": "Method not found"},
        }))
        .into_response(),
        Some("initialize") => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": protocol,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "legacy-external", "version": "1.0"},
            },
        }))
        .into_response(),
        Some("notifications/initialized") => StatusCode::ACCEPTED.into_response(),
        Some("tools/list") => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": [{
                    "name": "ping",
                    "description": "Plain 2025-03-26 tool without title or outputSchema",
                    "inputSchema": {"type": "object"},
                }],
            },
        }))
        .into_response(),
        Some("tools/call") => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "content": [{"type": "text", "text": "pong"}],
            },
        }))
        .into_response(),
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

#[tokio::test]
async fn external_mcp_accepts_2025_03_26_and_rejects_unknown_versions() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/mcp", post(protocol_fixture))
        .with_state("2025-03-26");
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mut external = Session::new(
        Endpoint::External,
        client_builder().build().unwrap(),
        Url::parse(&url).unwrap(),
        TOKEN,
        crate::mcp::DISCOVERY_BYTES,
    )
    .unwrap();
    external.initialize().await.unwrap();
    let tools = external.discover("legacy").await.unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].0, "ping");
    assert_eq!(tools[0].1["readOnly"], false);
    assert!(tools[0].1["outputSchema"].is_null());
    let output = external
        .call("ping", &json!({}), json!({}), None, 1024)
        .await
        .unwrap();
    assert!(output.contains("pong"));

    let mut gateway_session = Session::new(
        Endpoint::ApplicationGateway,
        client_builder().build().unwrap(),
        Url::parse(&url).unwrap(),
        TOKEN,
        crate::mcp::DISCOVERY_BYTES,
    )
    .unwrap();
    assert!(matches!(
        gateway_session.initialize().await,
        Err(GatewayError::Protocol)
    ));
    server.abort();

    let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_url = format!("http://{}/mcp", bad_listener.local_addr().unwrap());
    let bad_app = Router::new()
        .route("/mcp", post(protocol_fixture))
        .with_state("2024-11-05");
    let bad_server = tokio::spawn(async move { axum::serve(bad_listener, bad_app).await.unwrap() });
    let mut rejected = Session::new(
        Endpoint::External,
        client_builder().build().unwrap(),
        Url::parse(&bad_url).unwrap(),
        TOKEN,
        crate::mcp::DISCOVERY_BYTES,
    )
    .unwrap();
    assert!(matches!(
        rejected.initialize().await,
        Err(GatewayError::Protocol)
    ));
    bad_server.abort();
}
