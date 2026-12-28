use super::*;

#[derive(Clone, Copy)]
enum WriteTaskReply {
    Immediate,
    Inline,
    Completed,
    CompletedBeforeRemoval,
    Failed,
    Unknown,
}

async fn write_task_server(reply: WriteTaskReply) -> TestResult<super::subscription::Server> {
    use super::subscription::{Server, response};
    use hyper::StatusCode;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    Ok(Server::serve(listener, move |request, body| {
        let auth = &request.headers()["authorization"];
        assert_eq!(auth, "Bearer oauth-write-token");
        let message: Value = serde_json::from_slice(&body).unwrap();
        let params = &message["params"];
        let task = |status: &str| {
            let now = chrono::Utc::now().to_rfc3339();
            json!({
                "taskId": "t-write-1",
                "status": status,
                "pollIntervalMs": 1000,
                "ttlMs": 60000,
                "createdAt": now,
                "lastUpdatedAt": now,
            })
        };
        let body = match message["method"].as_str() {
            Some("server/discover") => json!({
                "jsonrpc": "2.0",
                "id": message["id"],
                "result": {
                    "resultType": "complete",
                    "supportedVersions": ["2026-07-28"],
                    "capabilities": {
                        "tools": {},
                        "extensions": {"io.modelcontextprotocol/tasks": {}},
                    },
                },
            }),
            Some("tools/call") if matches!(reply, WriteTaskReply::Immediate) => {
                let content = json!([{"type": "text", "text": "issue #42 created"}]);
                json!({"jsonrpc":"2.0","id":message["id"],"result":{"resultType":"complete","content":content}})
            }
            Some("tools/call") if matches!(reply, WriteTaskReply::Inline) => {
                let result = match params["requestState"].as_str() {
                    None => json!({"resultType":"input_required", "requestState":"first"}),
                    Some("first") => json!({
                        "resultType":"input_required", "requestState":"opaque",
                        "inputRequests":{"repo":{"method":"elicitation/create","params":{
                            "mode":"form", "message":"Which repository?",
                            "requestedSchema":{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}
                        }}}
                    }),
                    Some("opaque") => {
                        assert_eq!(
                            params["inputResponses"],
                            json!({"repo":{"action":"accept","content":{"name":"patina"}}})
                        );
                        json!({"resultType":"complete","content":[{"type":"text","text":"issue #42 created"}]})
                    }
                    other => panic!("unexpected request state: {other:?}"),
                };
                json!({"jsonrpc":"2.0","id":message["id"],"result":result})
            }
            Some("tools/call") => {
                assert!(
                    params["_meta"]["io.modelcontextprotocol/clientCapabilities"]["extensions"]
                        ["io.modelcontextprotocol/tasks"]
                        .is_object()
                );
                let mut created = task("working");
                created["resultType"] = json!("task");
                json!({"jsonrpc": "2.0", "id": message["id"], "result": created})
            }
            Some("tasks/get") if params["taskId"] == "t-write-1" => match reply {
                WriteTaskReply::Immediate | WriteTaskReply::Inline => {
                    panic!("a write without a task must not poll")
                }
                WriteTaskReply::Completed | WriteTaskReply::CompletedBeforeRemoval => {
                    let mut done = task("completed");
                    done["result"] =
                        json!({"content": [{"type": "text", "text": "issue #42 created"}]});
                    json!({"jsonrpc": "2.0", "id": message["id"], "result": done})
                }
                WriteTaskReply::Failed => {
                    let mut failed = task("failed");
                    failed["error"] = json!({"code": -32000, "message": "quota exceeded"});
                    json!({"jsonrpc": "2.0", "id": message["id"], "result": failed})
                }
                WriteTaskReply::Unknown => json!({
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "error": {"code": -32602, "message": "Unknown task"},
                }),
            },
            method => panic!("unexpected write task server request: {method:?}"),
        };
        std::future::ready(response(
            StatusCode::OK,
            "application/json",
            body.to_string(),
        ))
    }))
}

#[expect(
    clippy::too_many_lines,
    reason = "One fixture sets up the OAuth server, connection, session and run in order"
)]
async fn enqueue_external_write(
    fixture: &Fixture,
    server_url: &str,
) -> TestResult<(ClaimedRun, Uuid)> {
    use patina_store::gateway::oauth::{
        ConnectOutcome, ConnectRequest, NewTokens, OAuthClient, OAuthTarget, OAuthWrite,
        add_return_uri, complete_connect, configure_server, redeem_ticket, start_connect,
        take_callback,
    };

    let server: Uuid = query_scalar(
        "INSERT INTO mcp_server (application_id, name, url, allow_writes)
         VALUES ($1, 'docs', $2, true)
         RETURNING id",
    )
    .bind(fixture.app.0)
    .bind(server_url)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        configure_server(
            &fixture.pool,
            fixture.app,
            server,
            &OAuthTarget {
                issuer: "https://auth.example",
                resource: server_url,
                scopes: &[],
                issuer_in_callback: true,
            },
            &OAuthClient::MetadataDocument {
                client_id: "https://router.example/client",
            },
        )
        .await?,
        OAuthWrite::Saved
    );
    add_return_uri(&fixture.pool, fixture.app, "https://app.example/done")
        .await?
        .ok_or("return uri not added")?;
    let ticket = Uuid::now_v7().to_string();
    let state = Uuid::now_v7().to_string();
    let ConnectOutcome::Started { connection_id, .. } = start_connect(
        &fixture.pool,
        &ConnectRequest {
            app: fixture.app,
            server,
            tenant: "tenant",
            actor: "actor",
            return_uri: "https://app.example/done",
            client_state: None,
            ticket: &ticket,
            pkce_verifier: "fixture-pkce-verifier",
        },
    )
    .await?
    else {
        return Err("oauth connect did not start".into());
    };
    redeem_ticket(&fixture.pool, &ticket, &state)
        .await?
        .ok_or("ticket not redeemed")?;
    let attempt = take_callback(&fixture.pool, &state)
        .await?
        .ok_or("callback not taken")?;
    assert!(
        complete_connect(
            &fixture.pool,
            &attempt,
            &NewTokens {
                access_token: "oauth-write-token",
                refresh_token: None,
                access_expires_at: None,
                granted_scopes: &[],
            },
        )
        .await?
    );
    let session = fixture.session().await?;
    let admission = RunAdmission {
        application_id: fixture.app,
        session_id: session,
        idempotency_key: "external-write-task",
        request_digest: &[4; 32],
        include_receipt: true,
        input: &json!({"kind": "text", "text": "create the issue"}),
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
        server_id: server,
        auth_mode: McpAuthMode::OauthConnection,
        bearer: None,
        connection_id: Some(connection_id),
        tools: McpToolSelection::All,
        resources: Vec::new(),
        prompt: None,
    }];
    let requested = RequestedTools {
        mcp_servers: &selection,
        ..Default::default()
    };
    enable_forwarding(fixture, session.0).await?;
    assert!(matches!(
        accept_run_with_tools(&fixture.pool, &admission, requested).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let claim = fixture.claim().await?;
    Ok((claim, server))
}

async fn write_operation_state(fixture: &Fixture, run: RunId) -> TestResult<String> {
    Ok(query_scalar(
        "SELECT state FROM gateway_operation
         WHERE application_id = $1 AND run_id = $2 AND effect = 'write'",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?)
}

struct WriteTaskOutcome {
    fixture: Fixture,
    run: RunId,
    parked_write_state: String,
    responses: Vec<Vec<(String, bool, String)>>,
}

fn write_script(catalog: &patina_tools::Catalog) -> super::tool_calls::ProviderScript {
    use super::tool_calls::{ProviderScript, turn};
    let reference = &catalog.deferred().next().unwrap().1.reference;
    ProviderScript::new(
        catalog,
        [
            Ok(turn(&[(
                "write",
                "call_tool",
                json!({"ref":reference,"arguments_json":"{}"}),
            )])),
            Ok(Message::assistant().with_text("done")),
        ],
    )
}

#[expect(
    clippy::too_many_lines,
    reason = "Exercise both attempts of the same write in one fixture"
)]
async fn run_write_task(reply: WriteTaskReply) -> TestResult<WriteTaskOutcome> {
    use crate::{agent::ModelSource, gateway::RunTools};

    let server_handle = write_task_server(reply).await?;
    let server_url = format!("https://{}.mcp.example/mcp", Uuid::now_v7());
    TASK_SERVERS
        .lock()
        .unwrap()
        .insert(server_url.clone(), format!("{}/mcp", server_handle.base));

    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_external_write(&fixture, &server_url).await?;
    let run = claim.fence.run_id;
    let live =
        patina_store::gateway::external::live_servers(&fixture.pool, claim.fence, Some(server))
            .await?
            .pop()
            .ok_or("missing live connection")?;
    let external =
        ExternalTools::write_fixture(&fixture.pool, claim.fence, server, "mcp_docs_create")
            .with_connector(&live, task_fixture);
    let catalog = external
        .catalog()
        .map_err(|_| "external catalog failed")?
        .with_discovery(true)?;
    let provider = write_script(&catalog);
    let tools = RunTools {
        reporting: None,
        workspace: None,
        gateway: None,
        external: Some(&external),
        platform: None,
        skills: None,
        delivery: None,
    };
    let stop = CancellationToken::new();
    let worker = fixture.worker();
    worker
        .supervise(&claim, &stop, |agent| {
            let (provider, catalog, tools) = (&provider, &catalog, &tools);
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                    .await
            }
        })
        .await;
    super::tool_calls::answer_write(
        &fixture,
        run,
        patina_contracts::v1::AnswerRunInputRequest::Approve,
    )
    .await?;
    let approved = fixture.claim().await?;
    let allowed =
        ExternalTools::write_fixture(&fixture.pool, approved.fence, server, "mcp_docs_create")
            .with_connector(&live, task_fixture);
    let approved_tools = RunTools {
        external: Some(&allowed),
        ..tools
    };
    worker
        .supervise(&approved, &stop, |agent| {
            let (provider, catalog, tools) = (&provider, &catalog, &approved_tools);
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                    .await
            }
        })
        .await;
    assert_eq!(fixture.snapshot(run).await?.status, "waiting_mcp_task");
    let parked_write_state = write_operation_state(&fixture, run).await?;

    if matches!(reply, WriteTaskReply::Inline) {
        super::tool_calls::answer_write(
            &fixture,
            run,
            patina_contracts::v1::AnswerRunInputRequest::Accept {
                content: Some(serde_json::from_value(json!({"name":"patina"}))?),
            },
        )
        .await?;
    } else {
        make_due(&fixture, run).await?;
        crate::gateway::tasks::poll_due_with(
            &fixture.pool,
            Some(fixture.app),
            "supervisor",
            &crate::gateway::Gateways::default(),
            task_fixture,
        )
        .await;
    }
    assert_eq!(fixture.snapshot(run).await?.status, "queued");

    let resumed = fixture.claim().await?;
    assert!(resumed.resumed);
    let catalog = match reply {
        WriteTaskReply::CompletedBeforeRemoval => {
            patina_tools::Catalog::new([])?.with_discovery(true)?
        }
        _ => catalog,
    };
    let resumed_external =
        ExternalTools::write_fixture(&fixture.pool, resumed.fence, server, "mcp_docs_create")
            .with_connector(&live, task_fixture);
    let resumed_tools = RunTools {
        external: Some(&resumed_external),
        ..tools
    };
    worker
        .supervise(&resumed, &stop, |agent| {
            let (provider, catalog, tools) = (&provider, &catalog, &resumed_tools);
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                    .await
            }
        })
        .await;
    TASK_SERVERS.lock().unwrap().remove(&server_url);

    let responses = provider.responses.lock().unwrap().clone();
    Ok(WriteTaskOutcome {
        fixture,
        run,
        parked_write_state,
        responses,
    })
}

#[tokio::test]
async fn an_always_approved_tool_writes_again_without_asking() -> TestResult {
    use super::tool_calls::{ProviderScript, answer_write, turn};
    use crate::{agent::ModelSource, gateway::RunTools};
    use patina_contracts::v1::AnswerRunInputRequest;

    let server_handle = write_task_server(WriteTaskReply::Immediate).await?;
    let server_url = format!("https://{}.mcp.example/mcp", Uuid::now_v7());
    TASK_SERVERS
        .lock()
        .unwrap()
        .insert(server_url.clone(), format!("{}/mcp", server_handle.base));
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_external_write(&fixture, &server_url).await?;
    let run = claim.fence.run_id;
    let live =
        patina_store::gateway::external::live_servers(&fixture.pool, claim.fence, Some(server))
            .await?
            .pop()
            .ok_or("missing live connection")?;
    let catalog =
        ExternalTools::write_fixture(&fixture.pool, claim.fence, server, "mcp_docs_create")
            .with_connector(&live, task_fixture)
            .catalog()
            .map_err(|_| "external catalog failed")?
            .with_discovery(true)?;
    let reference = catalog.deferred().next().unwrap().1.reference.clone();
    let call = |id: &'static str| {
        turn(&[(
            id,
            "call_tool",
            json!({"ref": reference, "arguments_json": "{}"}),
        )])
    };
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(call("first")),
            Ok(call("second")),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    let worker = fixture.worker();
    let stop = CancellationToken::new();
    let mut claim = claim;
    for status in ["waiting_mcp_task", "succeeded"] {
        let external =
            ExternalTools::write_fixture(&fixture.pool, claim.fence, server, "mcp_docs_create")
                .with_connector(&live, task_fixture);
        let tools = RunTools {
            reporting: None,
            workspace: None,
            gateway: None,
            external: Some(&external),
            platform: None,
            skills: None,
            delivery: None,
        };
        worker
            .supervise(&claim, &stop, |agent| {
                let (provider, catalog, tools) = (&provider, &catalog, &tools);
                async move {
                    agent
                        .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                        .await
                }
            })
            .await;
        assert_eq!(fixture.snapshot(run).await?.status, status);
        if status == "waiting_mcp_task" {
            answer_write(&fixture, run, AnswerRunInputRequest::ApproveAlways).await?;
            claim = fixture.claim().await?;
        }
    }
    TASK_SERVERS.lock().unwrap().remove(&server_url);

    let (writes, asked): (i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM gateway_operation
                 WHERE (application_id,run_id)=($1,$2) AND effect='write' AND state='succeeded'),
                (SELECT count(*) FROM run_input WHERE (application_id,run_id)=($1,$2))",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((writes, asked), (2, 1));
    let responses = provider.responses.lock().unwrap().clone();
    let results: Vec<_> = responses
        .iter()
        .flatten()
        .map(|(id, is_error, text)| (id.as_str(), *is_error, text.contains("issue #42 created")))
        .collect();
    assert_eq!(results, [("first", false, true), ("second", false, true)]);
    Ok(())
}

#[tokio::test]
async fn inline_write_resumes_with_the_original_state_and_answer() -> TestResult {
    let outcome = Box::pin(run_write_task(WriteTaskReply::Inline)).await?;
    assert_eq!(outcome.parked_write_state, "task_pending");
    assert_eq!(
        outcome.fixture.snapshot(outcome.run).await?.status,
        "succeeded"
    );
    assert_eq!(
        write_operation_state(&outcome.fixture, outcome.run).await?,
        "succeeded"
    );
    let (id, is_error, text) = &outcome.responses[0][0];
    assert_eq!(id, "write");
    assert!(!is_error && text.contains("issue #42 created"));
    Ok(())
}

#[tokio::test]
async fn an_approved_write_that_becomes_a_task_parks_and_settles_when_completed() -> TestResult {
    let outcome = Box::pin(run_write_task(WriteTaskReply::Completed)).await?;
    assert_eq!(outcome.parked_write_state, "task_pending");
    let status = outcome.fixture.snapshot(outcome.run).await?.status;
    assert_eq!(status, "succeeded");
    let state = write_operation_state(&outcome.fixture, outcome.run).await?;
    assert_eq!(state, "succeeded");
    assert_eq!(outcome.responses.len(), 1);
    assert_eq!(outcome.responses[0].len(), 1);
    let (id, is_error, text) = &outcome.responses[0][0];
    assert_eq!(id, "write");
    assert!(!is_error);
    assert!(text.contains("issue #42 created"), "{text}");
    Ok(())
}

#[tokio::test]
async fn a_failed_write_task_marks_the_write_failed_and_tells_the_model() -> TestResult {
    let outcome = Box::pin(run_write_task(WriteTaskReply::Failed)).await?;
    assert_eq!(outcome.parked_write_state, "task_pending");
    let status = outcome.fixture.snapshot(outcome.run).await?.status;
    assert_eq!(status, "succeeded");
    let state = write_operation_state(&outcome.fixture, outcome.run).await?;
    assert_eq!(state, "failed");
    assert_eq!(outcome.responses.len(), 1);
    assert_eq!(outcome.responses[0].len(), 1);
    let (id, is_error, text) = &outcome.responses[0][0];
    assert_eq!(id, "write");
    assert!(*is_error);
    assert_eq!(text, "The task failed.");
    Ok(())
}

#[tokio::test]
async fn a_missing_binding_on_resume_stops_before_disclosing_a_write_result() -> TestResult {
    let outcome = Box::pin(run_write_task(WriteTaskReply::CompletedBeforeRemoval)).await?;
    assert!(outcome.responses.is_empty());
    assert_eq!(
        outcome.fixture.snapshot(outcome.run).await?.status,
        "needs_attention"
    );
    assert_eq!(
        write_operation_state(&outcome.fixture, outcome.run).await?,
        "sent"
    );
    Ok(())
}

#[tokio::test]
async fn an_unknown_write_task_leaves_the_write_unsettled_and_needs_attention() -> TestResult {
    let outcome = Box::pin(run_write_task(WriteTaskReply::Unknown)).await?;
    assert_eq!(outcome.parked_write_state, "task_pending");
    let status = outcome.fixture.snapshot(outcome.run).await?.status;
    assert_eq!(status, "needs_attention");
    let state = write_operation_state(&outcome.fixture, outcome.run).await?;
    assert_ne!(state, "succeeded");
    assert_ne!(state, "failed");
    assert_eq!(state, "sent");
    assert!(outcome.responses.is_empty());
    let events = outcome.fixture.events(outcome.run).await?;
    assert!(events.iter().any(|(_, kind, payload)| kind == "tool.completed"
        && payload["outcome"] == "uncertain"));
    Ok(())
}
