use super::*;

/// A 2026-07-28 server: no sessions, `server/discover`, and per-request `_meta`.
async fn modern_server(input_required: bool) -> (String, Recorded, tokio::task::JoinHandle<()>) {
    async fn mcp(
        State((seen, input_required)): State<(Recorded, bool)>,
        method: Method,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::response::Response {
        if method != Method::POST {
            return StatusCode::METHOD_NOT_ALLOWED.into_response();
        }
        let request: Value = serde_json::from_slice(&body).unwrap();
        seen.lock().unwrap().push((headers, request.clone()));
        let id = request["id"].clone();
        let result = match request["method"].as_str() {
            Some("server/discover") => json!({"resultType":"complete",
                "supportedVersions":["2026-07-28"],"capabilities":{"tools":{}},
                "_meta":{"io.modelcontextprotocol/serverInfo":{"name":"modern","version":"1"}}}),
            Some("tools/list") => json!({"resultType":"complete","ttlMs":1250,"tools":[
                {"name":"Get-Order","inputSchema":{"type":"object"},"annotations":{"readOnlyHint":true}},
                {"name":"By-Region","inputSchema":{"type":"object","properties":{
                    "region":{"type":"string","x-mcp-header":"Region"}}},"annotations":{"readOnlyHint":true}}
            ]}),
            Some("tools/call")
                if input_required && request["params"].get("inputResponses").is_none() =>
            {
                json!({"resultType":"input_required","requestState":"round-1",
                    "inputRequests":{"ask":{"method":"elicitation/create","params":{
                        "mode":"form","message":"Which repository?",
                        "requestedSchema":{"type":"object",
                            "properties":{"repo":{"type":"string"}},"required":["repo"]}}}}})
            }
            Some("tools/call") => {
                json!({"resultType":"complete","content":[{"type":"text","text":"ok"}]})
            }
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}})),
                )
                    .into_response();
            }
        };
        Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
    }

    let seen: Recorded = std::sync::Arc::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/mcp", post(mcp).get(mcp).delete(mcp))
        .with_state((std::sync::Arc::clone(&seen), input_required));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, seen, server)
}

#[tokio::test]
async fn external_server_on_2026_07_28_is_used_without_a_session() {
    let (url, seen, server) = modern_server(false).await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    let listing = session.tool_list("modern").await.unwrap();
    assert_eq!(listing.ttl, Some(std::time::Duration::from_millis(1250)));
    let tools = listing.tools;
    let result = session
        .call_result("Get-Order", &json!({"id":7}), json!(null), None, 4096)
        .await
        .unwrap();
    session.close().await.unwrap();
    assert!(result.contains("ok"));
    assert_eq!(
        tools
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["Get-Order"]
    );
    let seen = seen.lock().unwrap();
    let methods: Vec<_> = seen
        .iter()
        .map(|(_, body)| body["method"].clone())
        .collect();
    assert_eq!(
        methods,
        [
            json!("server/discover"),
            json!("tools/list"),
            json!("tools/call")
        ]
    );
    for (headers, body) in seen.iter() {
        assert_eq!(headers[PROTOCOL], MODERN);
        assert_eq!(headers[METHOD], body["method"].as_str().unwrap());
        assert!(headers.get(SESSION).is_none());
        let meta = &body["params"]["_meta"];
        assert_eq!(meta["io.modelcontextprotocol/protocolVersion"], MODERN);
        assert_eq!(meta["io.modelcontextprotocol/clientInfo"]["name"], "patina");
        assert!(meta["io.modelcontextprotocol/clientCapabilities"].is_object());
        assert!(meta.get("patina/gateway").is_none());
    }
    let call = &seen[2].0;
    assert_eq!(call[NAME], "Get-Order");
    assert_eq!(
        call.get(AUTHORIZATION).and_then(|v| v.to_str().ok()),
        Some("Bearer fixture-bearer-token-2025")
    );
    server.abort();
}

#[tokio::test]
async fn an_input_required_result_is_refused() {
    let (url, _, server) = modern_server(true).await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    let result = session
        .call_result("Get-Order", &json!({"id":7}), json!(null), None, 4096)
        .await;
    assert!(matches!(result, Err(GatewayError::Protocol)));
    server.abort();
}

#[tokio::test]
async fn a_tool_call_streams_progress_and_counts_log_messages_before_its_result() {
    async fn mcp(body: Bytes) -> axum::response::Response {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let id = request["id"].clone();
        let result = match request["method"].as_str() {
            Some("server/discover") => json!({"resultType":"complete",
                "supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}}),
            Some("tools/call") => {
                let token = request["params"]["_meta"]["progressToken"].clone();
                let notice = |method: &str, params: Value| {
                    format!(
                        "data: {}\n\n",
                        json!({"jsonrpc":"2.0","method":method,"params":params})
                    )
                };
                let stream = [
                    notice("notifications/tools/list_changed", json!({})),
                    notice(
                        "notifications/progress",
                        json!({"progressToken": token, "progress": 1, "total": 2, "message": "halfway"}),
                    ),
                    notice(
                        "notifications/message",
                        json!({"level": "warning", "data": "private detail"}),
                    ),
                    notice(
                        "notifications/progress",
                        json!({"progressToken": token, "progress": 2, "total": 2}),
                    ),
                    format!(
                        "data: {}\n\n",
                        json!({"jsonrpc":"2.0","id":id,"result":{"resultType":"complete",
                            "content":[{"type":"text","text":"done"}]}})
                    ),
                ]
                .concat();
                return ([(CONTENT_TYPE, "text/event-stream")], stream).into_response();
            }
            _ => return StatusCode::BAD_REQUEST.into_response(),
        };
        Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/mcp", post(mcp)))
            .await
            .unwrap();
    });
    let mut session = external_session(&url);
    let progress = session.progress();
    let (changed, marked) = watch::channel(false);
    session.on_tools_changed(move || {
        changed.send_replace(true);
    });
    session.initialize().await.unwrap();
    let result = session
        .call_result("Slow", &json!({}), json!(null), None, 4096)
        .await
        .unwrap();
    assert!(result.contains("done"));
    assert_eq!(
        *progress.borrow(),
        Some(crate::mcp::Progress {
            progress: 2.0,
            total: Some(2.0),
            message: None
        })
    );
    assert_eq!(session.logged(), [("warning", 1)]);
    assert!(*marked.borrow());
    server.abort();
}

#[tokio::test]
async fn a_form_the_server_asks_for_is_answered_on_a_retry_with_its_state() {
    let (url, seen, server) = modern_server(true).await;
    let mut session = external_session(&url);
    session.answer_elicitation();
    session.initialize().await.unwrap();
    let CallRound::InputRequired(asked) = session
        .call_round("Get-Order", &json!({"id":7}), json!(null), 4096, None)
        .await
        .unwrap()
    else {
        panic!("the server asks first");
    };
    assert_eq!(asked.state.as_deref(), Some("round-1"));
    assert_eq!(asked.requests[0].0, "ask");
    let continuation = Continuation {
        answers: [(
            "ask".to_owned(),
            ElicitationAnswer::Accept {
                content: json!({"repo": "router"}).as_object().cloned(),
            },
        )]
        .into(),
        state: asked.state,
    };
    let CallRound::Complete(done) = session
        .call_round(
            "Get-Order",
            &json!({"id":7}),
            json!(null),
            4096,
            Some(&continuation),
        )
        .await
        .unwrap()
    else {
        panic!("the answered call completes");
    };
    assert_eq!(done.is_error, None);
    let seen = seen.lock().unwrap();
    let calls: Vec<&Value> = seen
        .iter()
        .filter(|(_, body)| body["method"] == "tools/call")
        .map(|(_, body)| body)
        .collect();
    assert_eq!(
        calls[0]["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"],
        json!({"elicitation": {"form": {}, "url": {}}})
    );
    assert_eq!(calls[1]["params"]["requestState"], "round-1");
    assert_eq!(
        calls[1]["params"]["inputResponses"],
        json!({"ask": {"action": "accept", "content": {"repo": "router"}}})
    );
    assert_eq!(calls[1]["params"]["arguments"], json!({"id":7}));
    drop(seen);
    server.abort();
}

#[tokio::test]
async fn a_session_that_cannot_answer_refuses_input_required_and_advertises_nothing() {
    let (url, seen, server) = modern_server(true).await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    let result = session
        .call_round("Get-Order", &json!({"id":7}), json!(null), 4096, None)
        .await;
    assert!(matches!(result, Err(GatewayError::Protocol)));
    let continuation = Continuation::default();
    let result = session
        .call_round(
            "Get-Order",
            &json!({}),
            json!(null),
            4096,
            Some(&continuation),
        )
        .await;
    assert!(matches!(result, Err(GatewayError::Policy)));
    let seen = seen.lock().unwrap();
    let call = seen
        .iter()
        .find(|(_, body)| body["method"] == "tools/call")
        .unwrap();
    assert_eq!(
        call.1["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"],
        json!({})
    );
    drop(seen);
    server.abort();
}

#[test]
fn header_values_outside_visible_ascii_use_the_base64_sentinel() {
    assert_eq!(header_text("Get-Order").unwrap(), "Get-Order");
    assert_eq!(header_text("sipariş").unwrap(), "=?base64?c2lwYXJpxZ8=?=");
    assert_eq!(header_text(" padded").unwrap(), "=?base64?IHBhZGRlZA==?=");
}
