use super::*;

/// A 2026-07-28 server with the Tasks extension: a call becomes task `t-1` only when the
/// client declared the extension, except `Unasked`, which returns one regardless.
async fn task_server() -> (String, Recorded, tokio::task::JoinHandle<()>) {
    async fn mcp(
        State(seen): State<Recorded>,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::response::Response {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let answered = {
            let mut seen = seen.lock().unwrap();
            seen.push((headers, request.clone()));
            seen.iter()
                .any(|(_, body)| body["method"] == "tasks/update")
        };
        let id = request["id"].clone();
        let params = &request["params"];
        let declared = params["_meta"]["io.modelcontextprotocol/clientCapabilities"]["extensions"]
            ["io.modelcontextprotocol/tasks"]
            .is_object();
        let task = |status: &str| {
            json!({"taskId":"t-1","status":status,"pollIntervalMs":500,"ttlMs":60000,
                "createdAt":"2026-12-09T10:00:00Z","lastUpdatedAt":"2026-12-09T10:00:01Z",
                "statusMessage":"step\u{202E} one"})
        };
        let result = match request["method"].as_str() {
            Some("server/discover") => json!({"resultType":"complete",
                "supportedVersions":["2026-07-28"],
                "capabilities":{"tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}}}),
            Some("tools/call") if declared || params["name"] == "Unasked" => {
                let mut created = task("working");
                created["resultType"] = json!("task");
                created
            }
            Some("tools/call") => {
                json!({"resultType":"complete","content":[{"type":"text","text":"now"}]})
            }
            Some("tasks/get") if params["taskId"] != "t-1" => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32602,"message":"Task not found"}})),
                )
                    .into_response();
            }
            Some("tasks/get") if answered => {
                let mut done = task("completed");
                done["result"] = json!({"content":[{"type":"text","text":"done"}]});
                done
            }
            Some("tasks/get") => {
                let mut asking = task("input_required");
                asking["inputRequests"] = json!({"ask":{"method":"elicitation/create","params":{
                    "mode":"form","message":"Which repository?",
                    "requestedSchema":{"type":"object","properties":{"repo":{"type":"string"}}}}}});
                asking
            }
            Some("tasks/update" | "tasks/cancel") => json!({"resultType":"complete"}),
            _ => return StatusCode::BAD_REQUEST.into_response(),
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

async fn task_session(url: &str) -> Session {
    let mut session = external_session(url);
    session.enable_tasks();
    session.initialize().await.unwrap();
    session
}

#[tokio::test]
async fn a_tool_call_that_becomes_a_task_is_polled_answered_and_finished_from_a_new_session() {
    let (url, seen, server) = task_server().await;
    let mut session = task_session(&url).await;
    let CallRound::Task(task) = session
        .call_round("Build", &json!({}), json!(null), 4096, None)
        .await
        .unwrap()
    else {
        panic!("the server turns the call into a task");
    };
    assert_eq!(task.task_id, "t-1");
    assert_eq!(task.status, TaskStatus::Working);
    assert_eq!(task.status_message.as_deref(), Some("step  one"));
    drop(session);

    let mut later = task_session(&url).await;
    let TaskState::InputRequired(asked) = later.get_task("t-1", None, 4096).await.unwrap().state
    else {
        panic!("the task asks the end user");
    };
    assert_eq!(asked[0].0, "ask");
    let answers = [(
        "ask".to_owned(),
        ElicitationAnswer::Accept {
            content: json!({"repo": "router"}).as_object().cloned(),
        },
    )]
    .into();
    later.update_task("t-1", &answers, 4096).await.unwrap();
    let TaskState::Completed(done) = later.get_task("t-1", None, 4096).await.unwrap().state else {
        panic!("the answered task completes");
    };
    assert_eq!(done.is_error, None);
    later.cancel_task("t-1", 4096).await.unwrap();
    server.abort();

    let seen = seen.lock().unwrap();
    let call = seen
        .iter()
        .find(|(_, body)| body["method"] == "tools/call")
        .unwrap();
    let meta = &call.1["params"]["_meta"];
    assert!(
        meta["io.modelcontextprotocol/clientCapabilities"]["extensions"]
            ["io.modelcontextprotocol/tasks"]
            .is_object()
    );
    assert!(
        meta.get("progressToken").is_none(),
        "a task reports no progress notifications"
    );
    let task_calls: Vec<_> = seen
        .iter()
        .filter(|(_, body)| {
            body["method"]
                .as_str()
                .is_some_and(|m| m.starts_with("tasks/"))
        })
        .collect();
    assert_eq!(task_calls.len(), 4);
    for (headers, body) in task_calls {
        assert_eq!(headers[NAME], "t-1");
        assert_eq!(headers[METHOD], body["method"].as_str().unwrap());
    }
    let update = seen
        .iter()
        .find(|(_, body)| body["method"] == "tasks/update")
        .unwrap();
    assert_eq!(
        update.1["params"]["inputResponses"],
        json!({"ask": {"action": "accept", "content": {"repo": "router"}}})
    );
}

#[tokio::test]
async fn tasks_are_used_only_when_asked_and_a_lost_task_is_told_apart() {
    let (url, seen, server) = task_server().await;
    let mut session = task_session(&url).await;
    assert!(matches!(
        session.get_task("gone", None, 4096).await,
        Err(GatewayError::TaskNotFound)
    ));

    let mut plain = external_session(&url);
    plain.initialize().await.unwrap();
    let CallRound::Complete(_) = plain
        .call_round("Build", &json!({}), json!(null), 4096, None)
        .await
        .unwrap()
    else {
        panic!("without the extension the call completes at once");
    };
    assert!(matches!(
        plain
            .call_round("Unasked", &json!({}), json!(null), 4096, None)
            .await,
        Err(GatewayError::Protocol)
    ));
    assert!(matches!(
        plain.get_task("t-1", None, 4096).await,
        Err(GatewayError::Policy)
    ));
    server.abort();
    let seen = seen.lock().unwrap();
    let plain_call = seen
        .iter()
        .find(|(_, body)| body["method"] == "tools/call")
        .unwrap();
    assert_eq!(
        plain_call.1["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"],
        json!({})
    );
}
