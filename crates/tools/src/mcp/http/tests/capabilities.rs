use super::*;

/// A 2026-07-28 server that offers only resources and prompts, with two resource pages.
async fn content_server() -> (String, Recorded, tokio::task::JoinHandle<()>) {
    async fn mcp(
        State(seen): State<Recorded>,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::response::Response {
        let request: Value = serde_json::from_slice(&body).unwrap();
        seen.lock().unwrap().push((headers, request.clone()));
        let id = request["id"].clone();
        let params = &request["params"];
        let result = match request["method"].as_str() {
            Some("server/discover") => json!({"resultType":"complete",
                "supportedVersions":["2026-07-28"],"capabilities":{"resources":{},"prompts":{}}}),
            Some("resources/list") if params["cursor"].is_null() => json!({"resultType":"complete",
                "resources":[{"uri":"docs://guide","name":"guide","mimeType":"text/markdown",
                    "icons":[{"src":"https://x"}]}],"nextCursor":"2"}),
            Some("resources/list") => json!({"resultType":"complete",
                "resources":[{"uri":"docs://logo","name":"logo","mimeType":"image/png"}]}),
            Some("resources/templates/list") => json!({"resultType":"complete",
                "resourceTemplates":[{"uriTemplate":"docs://pages/{id}","name":"page"}]}),
            Some("resources/read") => json!({"resultType":"complete","contents":[
                {"uri": params["uri"], "mimeType":"text/markdown","text":"# Guide"}]}),
            Some("prompts/list") => json!({"resultType":"complete","prompts":[
                {"name":"triage","description":"Triage an issue",
                 "arguments":[{"name":"issue","required":true}]}]}),
            Some("prompts/get") => json!({"resultType":"complete","messages":[
                {"role":"user","content":{"type":"text",
                    "text": format!("Triage {}", params["arguments"]["issue"].as_str().unwrap())}},
                {"role":"assistant","content":[{"type":"resource_link","uri":"https://x.example"}]}]}),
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
        .route("/mcp", post(mcp))
        .with_state(std::sync::Arc::clone(&seen));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, seen, server)
}

#[tokio::test]
async fn a_server_without_tools_still_lists_and_reads_resources_and_prompts() {
    let (url, seen, server) = content_server().await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    assert!(session.discover("docs").await.unwrap().is_empty());
    let catalog = session.list_resources().await.unwrap();
    assert_eq!(
        serde_json::to_value(&catalog).unwrap(),
        json!({"resources":[
            {"uri":"docs://guide","name":"guide","mimeType":"text/markdown"},
            {"uri":"docs://logo","name":"logo","mimeType":"image/png"}],
            "resourceTemplates":[{"uriTemplate":"docs://pages/{id}","name":"page"}]})
    );
    let read = session.read_resource("docs://guide", 4096).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&read).unwrap(),
        json!({"contents":[{"uri":"docs://guide","mimeType":"text/markdown","text":"# Guide"}]})
    );
    let prompts = session.list_prompts().await.unwrap();
    assert_eq!(prompts[0].name, "triage");
    assert!(prompts[0].arguments[0].required);
    let arguments = serde_json::Map::from_iter([("issue".to_owned(), json!("#42"))]);
    let prompt = session.get_prompt("triage", &arguments).await.unwrap();
    assert_eq!(
        prompt,
        "[user]\nTriage #42\n\n[assistant]\n[link to https://x.example, not read]"
    );
    session.close().await.unwrap();
    let seen = seen.lock().unwrap();
    let named: Vec<_> = seen
        .iter()
        .filter_map(|(headers, body)| {
            headers
                .get(NAME)
                .map(|name| (body["method"].clone(), name.to_str().unwrap().to_owned()))
        })
        .collect();
    assert_eq!(
        named,
        [
            (json!("resources/read"), "docs://guide".to_owned()),
            (json!("prompts/get"), "triage".to_owned())
        ]
    );
    server.abort();
}

#[test]
fn discover_answers_are_classified_by_era() {
    let reply = |value: Value| Ok::<_, GatewayError>(value);
    let modern = json!({"result":{"supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}}});
    let tools_only = Features {
        tools: true,
        ..Features::default()
    };
    assert_eq!(
        discovered_era(reply(modern), false).unwrap(),
        Era::Modern(tools_only)
    );
    let resources = json!({"result":{"supportedVersions":["2026-07-28"],
        "capabilities":{"resources":{},"prompts":{}}}});
    assert_eq!(
        discovered_era(reply(resources), false).unwrap(),
        Era::Modern(Features {
            tools: false,
            resources: true,
            prompts: true,
            tasks: false,
        })
    );
    let nothing = json!({"result":{"supportedVersions":["2026-07-28"],"capabilities":{}}});
    assert!(matches!(
        discovered_era(reply(nothing), false),
        Err(GatewayError::Protocol)
    ));
    let unknown = json!({"error":{"code":-32601,"message":"Method not found"}});
    assert_eq!(discovered_era(reply(unknown), true).unwrap(), Era::Legacy);
    let older = json!({"error":{"code":-32022,"data":{"supported":["2025-11-25"]}}});
    assert_eq!(discovered_era(reply(older), true).unwrap(), Era::Legacy);
    let none = json!({"error":{"code":-32022,"data":{"supported":["2027-01-01"]}}});
    assert!(matches!(
        discovered_era(reply(none), true),
        Err(GatewayError::Protocol)
    ));
    let mismatch = json!({"error":{"code":-32020,"message":"Header mismatch"}});
    assert!(matches!(
        discovered_era(reply(mismatch), true),
        Err(GatewayError::Protocol)
    ));
    assert_eq!(
        discovered_era(Err(GatewayError::Protocol), true).unwrap(),
        Era::Legacy
    );
    assert!(matches!(
        discovered_era(Err(GatewayError::ResponseWithheld), true),
        Err(GatewayError::ResponseWithheld)
    ));
}
