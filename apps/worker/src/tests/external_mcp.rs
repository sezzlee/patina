// file-length-exemption: External MCP tests reuse task servers to follow parked calls through input and write settlement.
use patina_contracts::v1::{CallerBearer, McpAuthMode, McpServerSelection, McpToolSelection};
use patina_store::{
    execution::{FinishState, Finished, finish_run},
    runs::{AcceptRunOutcome, RequestedTools, RunAdmission, accept_run_with_tools},
};
use patina_tools::{DispatchContext, DispatchOutcome};
use tokio::time::Instant;
use zeroize::Zeroizing;

use super::*;
use crate::{
    agent::RunError,
    gateway::{ExternalTools, Gateways},
};

pub(super) async fn enqueue_with_server(fixture: &Fixture) -> TestResult<(ClaimedRun, Uuid)> {
    enqueue_docs(fixture, Vec::new()).await
}

async fn enqueue_docs(
    fixture: &Fixture,
    resources: Vec<patina_contracts::v1::McpResourceAttachment>,
) -> TestResult<(ClaimedRun, Uuid)> {
    enqueue_at(fixture, resources, "https://mcp.example/mcp", false).await
}

async fn enqueue_at(
    fixture: &Fixture,
    resources: Vec<patina_contracts::v1::McpResourceAttachment>,
    url: &str,
    forward: bool,
) -> TestResult<(ClaimedRun, Uuid)> {
    let server: Uuid = query_scalar(
        "INSERT INTO mcp_server(application_id,name,url) VALUES($1,'docs',$2) RETURNING id",
    )
    .bind(fixture.app.0)
    .bind(url)
    .fetch_one(&fixture.pool)
    .await?;
    let session_id = fixture.session().await?;
    if forward {
        enable_forwarding(fixture, session_id.0).await?;
    }
    let admission = RunAdmission {
        application_id: fixture.app,
        session_id,
        idempotency_key: "external-mcp",
        request_digest: &[2; 32],
        include_receipt: true,
        input: &json!({"kind": "text", "text": "search the docs"}),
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
        auth_mode: McpAuthMode::CallerBearer,
        bearer: Some(CallerBearer {
            token: Zeroizing::new("caller-bearer".into()),
            expires_at: None,
        }),
        connection_id: None,
        tools: McpToolSelection::All,
        resources,
        prompt: None,
    }];
    let requested = RequestedTools {
        mcp_servers: &selection,
        ..Default::default()
    };
    let outcome = accept_run_with_tools(&fixture.pool, &admission, requested).await?;
    assert!(matches!(outcome, AcceptRunOutcome::Accepted(_)));
    let claim = fixture.claim().await?;
    assert_eq!(claim.external_servers, 1);
    Ok((claim, server))
}

#[tokio::test]
async fn an_expired_bearer_for_an_attachment_fails_before_contacting_the_server() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (claim, _) = enqueue_docs(
        &fixture,
        vec![patina_contracts::v1::McpResourceAttachment {
            uri: "docs://guide".into(),
        }],
    )
    .await?;
    query("UPDATE run_mcp_server SET bearer_expires_at = clock_timestamp() - interval '1 second' WHERE run_id = $1")
        .bind(claim.fence.run_id.0)
        .execute(&fixture.pool)
        .await?;
    let prepared = Gateways::default()
        .prepare_external(
            &fixture.pool,
            claim.fence,
            claim.external_servers,
            Instant::now() + Duration::from_secs(5),
        )
        .await;
    let Err(RunError::Failed(failure)) = prepared else {
        return Err("an expired bearer must fail the run".into());
    };
    assert!(matches!(
        failure.code,
        patina_contracts::v1::FailureCode::ToolGatewayUnavailable
    ));
    Ok(())
}

#[tokio::test]
async fn unreachable_tools_are_reported_by_search_but_an_unreachable_attachment_fails() -> TestResult
{
    use super::tool_calls::{ProviderScript, turn};
    use crate::{agent::ModelSource, gateway::RunTools};

    for required in [true, false] {
        let fixture = Fixture::new(None).await?;
        let resources = if required {
            vec![patina_contracts::v1::McpResourceAttachment {
                uri: "docs://guide".into(),
            }]
        } else {
            Vec::new()
        };
        let (claim, _) = enqueue_at(&fixture, resources, "https://127.0.0.1/mcp", false).await?;
        let prepared = Gateways::default()
            .prepare_external(
                &fixture.pool,
                claim.fence,
                claim.external_servers,
                Instant::now() + Duration::from_secs(5),
            )
            .await;
        if required {
            let Err(RunError::Failed(failure)) = prepared else {
                return Err("an unreachable resource must fail the run".into());
            };
            assert!(matches!(
                failure.code,
                patina_contracts::v1::FailureCode::ToolGatewayUnavailable
            ));
            assert_eq!(
                failure.message,
                "The external MCP server docs is unavailable."
            );
            continue;
        }
        let external = prepared
            .map_err(|_| "tool-only discovery failed the run")?
            .ok_or("missing external catalog")?;
        let catalog = external
            .catalog()
            .map_err(|_| "invalid catalog")?
            .with_discovery(true)?;
        let provider = ProviderScript::new(
            &catalog,
            [
                Ok(turn(&[("find", "search_tools", json!({"server":"docs"}))])),
                Ok(Message::assistant().with_text("done")),
            ],
        );
        let tools = RunTools {
            reporting: None,
            workspace: None,
            gateway: None,
            external: Some(&external),
            platform: None,
            skills: None,
            delivery: None,
        };
        let worker = fixture.worker();
        worker
            .supervise(&claim, &CancellationToken::new(), |agent| {
                let (provider, catalog, tools) = (&provider, &catalog, &tools);
                async move {
                    agent
                        .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                        .await
                }
            })
            .await;
        assert_eq!(
            fixture.snapshot(claim.fence.run_id).await?.status,
            "succeeded"
        );
        let results = provider.responses.lock().unwrap();
        let result: Value = serde_json::from_str(&results[0][0].2)?;
        assert_eq!(
            result,
            json!({"tools":[{"server":"docs","error":"unavailable","reason":"discovery_failed"}],"next_cursor":null})
        );
    }
    Ok(())
}

#[tokio::test]
async fn three_failed_calls_stop_contacting_the_server_and_mark_it_unavailable() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_with_server(&fixture).await?;
    let live =
        patina_store::gateway::external::live_servers(&fixture.pool, claim.fence, Some(server))
            .await?
            .pop()
            .ok_or("missing server")?;
    let name = "mcp_docs_search";
    let tools = ExternalTools::fixture(&fixture.pool, claim.fence, server, name)
        .with_connector(&live, task_fixture);
    let cancellation = CancellationToken::new();
    for attempt in 1..=4 {
        let context = DispatchContext::new(&cancellation);
        let DispatchOutcome::Failed(output) =
            tools.dispatch(name, &json!({}), &context, None).await
        else {
            return Err("expected a failed call".into());
        };
        if attempt < 4 {
            assert_eq!(
                output.model,
                patina_tools::mcp::GatewayError::Address.to_string()
            );
        } else {
            assert_eq!(
                output.model,
                patina_tools::mcp::GatewayError::RateLimited(None).to_string()
            );
        }
        assert_eq!(
            tools.unavailable_servers().contains_key("docs"),
            attempt >= 3
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_finished_run_cannot_call_an_external_tool() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_with_server(&fixture).await?;
    let tools = ExternalTools::fixture(&fixture.pool, claim.fence, server, "mcp_docs_search");
    assert_eq!(
        finish_run(&fixture.pool, claim.fence, Finished::Cancelled).await?,
        FinishState::Finished
    );
    let cancellation = CancellationToken::new();
    let context = DispatchContext::new(&cancellation);
    let outcome = tools
        .dispatch("mcp_docs_search", &json!({}), &context, None)
        .await;
    assert!(matches!(outcome, DispatchOutcome::RejectedWithMessage(_)));
    assert!(!context.was_sent());
    Ok(())
}

#[tokio::test]
async fn an_operator_change_during_the_run_stops_the_call_before_sending() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_with_server(&fixture).await?;
    let tools = ExternalTools::fixture(&fixture.pool, claim.fence, server, "mcp_docs_search");
    let changes = [
        "UPDATE mcp_server SET tool_ceiling = '{\"mode\":\"allowlist\",\"tools\":[\"fetch\"]}' WHERE id = $1",
        "UPDATE mcp_server SET tool_ceiling = '{\"mode\":\"all\"}', url = 'https://moved.example/mcp' WHERE id = $1",
    ];
    for change in changes {
        query(change).bind(server).execute(&fixture.pool).await?;
        let cancellation = CancellationToken::new();
        let context = DispatchContext::new(&cancellation);
        let outcome = tools
            .dispatch("mcp_docs_search", &json!({}), &context, None)
            .await;
        assert!(matches!(outcome, DispatchOutcome::RejectedWithMessage(_)));
        assert!(!context.was_sent());
    }
    Ok(())
}

#[tokio::test]
async fn external_tools_alone_allow_the_small_result_budget() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_with_server(&fixture).await?;
    let external = ExternalTools::fixture(&fixture.pool, claim.fence, server, "mcp_docs_search");
    let tools = crate::gateway::RunTools {
        reporting: None,
        workspace: None,
        gateway: None,
        external: Some(&external),
        platform: None,
        skills: None,
        delivery: None,
    };
    assert_eq!(
        patina_tools::Dispatcher::min_output_bytes(&tools),
        Some(128)
    );
    Ok(())
}

#[tokio::test]
async fn a_required_prompt_fails_when_the_connection_needs_authorizing_again() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let server: Uuid = query_scalar(
        "INSERT INTO mcp_server (application_id, name, url, auth_modes, oauth_issuer, oauth_resource)
         VALUES ($1, 'tracker', 'https://mcp.example/mcp', ARRAY['oauth_connection'],
                 'https://auth.example', 'https://mcp.example/mcp')
         RETURNING id",
    )
    .bind(fixture.app.0)
    .fetch_one(&fixture.pool)
    .await?;
    let connection: Uuid = query_scalar(
        "INSERT INTO mcp_oauth_connection (application_id, server_id, tenant_id, actor_id, issuer,
                resource, client_generation, status, token_generation, key_id, sealed_access_token)
         VALUES ($1, $2, 'tenant', 'actor', 'https://auth.example', 'https://mcp.example/mcp',
                 1, 'active', 1, 'k1', 'v1.sealed')
         RETURNING id",
    )
    .bind(fixture.app.0)
    .bind(server)
    .fetch_one(&fixture.pool)
    .await?;
    let admission = RunAdmission {
        application_id: fixture.app,
        session_id: fixture.session().await?,
        idempotency_key: "external-oauth",
        request_digest: &[3; 32],
        include_receipt: true,
        input: &json!({"kind": "text", "text": "list my issues"}),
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
        connection_id: Some(connection),
        tools: McpToolSelection::All,
        resources: Vec::new(),
        prompt: Some(patina_contracts::v1::McpPromptSelection {
            name: "issue".into(),
            arguments: std::collections::BTreeMap::new(),
        }),
    }];
    let requested = RequestedTools {
        mcp_servers: &selection,
        ..Default::default()
    };
    let outcome = accept_run_with_tools(&fixture.pool, &admission, requested).await?;
    assert!(matches!(outcome, AcceptRunOutcome::Accepted(_)));
    let claim = fixture.claim().await?;
    query("UPDATE mcp_oauth_connection SET status = 'reauthorization_required' WHERE id = $1")
        .bind(connection)
        .execute(&fixture.pool)
        .await?;
    let prepared = Gateways::default()
        .prepare_external(
            &fixture.pool,
            claim.fence,
            claim.external_servers,
            Instant::now() + Duration::from_secs(5),
        )
        .await;
    let Err(RunError::Failed(failure)) = prepared else {
        return Err("a connection that needs authorizing again must fail the run".into());
    };
    assert!(
        failure.message.contains("must be authorized again"),
        "{}",
        failure.message
    );
    Ok(())
}

#[tokio::test]
async fn progress_reaches_the_run_events_at_most_once_a_second_and_only_forward() -> TestResult {
    use patina_tools::mcp::Progress;
    use tokio::{sync::watch, time::sleep};

    use crate::gateway::progress;

    let fixture = Fixture::new(None).await?;
    let (claim, _) = enqueue_with_server(&fixture).await?;
    let step = |progress: f64| {
        Some(Progress {
            progress,
            total: Some(4.0),
            message: (progress > 3.0).then(|| "almost".to_owned()),
        })
    };
    let tool_call = Uuid::now_v7();
    let (sender, updates) = watch::channel(None);
    let started = Instant::now();
    let output = progress::report(
        &fixture.pool,
        claim.fence,
        Some(tool_call),
        updates,
        async {
            for value in [1.0, 2.0, 3.0] {
                sender.send_replace(step(value));
                tokio::task::yield_now().await;
            }
            sleep(Duration::from_millis(1300)).await;
            sender.send_replace(step(4.0));
            sleep(Duration::from_millis(1300)).await;
            "done"
        },
    )
    .await;
    assert_eq!(output, "done");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "progress never holds the call back"
    );
    let reported: Vec<Value> = fixture
        .events(claim.fence.run_id)
        .await?
        .into_iter()
        .filter(|(_, kind, _)| kind == "mcp.progress")
        .map(|(_, _, event)| event)
        .collect();
    assert!((2..=3).contains(&reported.len()), "{reported:?}");
    let values: Vec<f64> = reported
        .iter()
        .map(|event| event["progress"].as_f64().unwrap_or_default())
        .collect();
    assert!(
        values.windows(2).all(|pair| pair[0] < pair[1]),
        "{values:?}"
    );
    assert_eq!(
        reported.last(),
        Some(&json!({"toolCallId": tool_call, "progress": 4.0, "total": 4.0, "message": "almost"}))
    );

    // The lease may already have lapsed over the waits above; either way the fence is gone.
    finish_run(&fixture.pool, claim.fence, Finished::Cancelled).await?;
    let (sender, updates) = watch::channel(None);
    progress::report(
        &fixture.pool,
        claim.fence,
        Some(tool_call),
        updates,
        async {
            sender.send_replace(step(1.0));
            sleep(Duration::from_millis(100)).await;
            sender.send_replace(step(2.0));
            sleep(Duration::from_millis(1200)).await;
        },
    )
    .await;
    let after: usize = fixture
        .events(claim.fence.run_id)
        .await?
        .iter()
        .filter(|(_, kind, _)| kind == "mcp.progress")
        .count();
    assert_eq!(
        after,
        reported.len(),
        "a finished run takes no more progress"
    );
    Ok(())
}

#[tokio::test]
async fn a_write_the_run_may_not_ask_for_is_refused_before_contacting_the_server() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_with_server(&fixture).await?;
    let tools = ExternalTools::write_fixture(&fixture.pool, claim.fence, server, "mcp_docs_create");
    let cancellation = CancellationToken::new();
    let context = DispatchContext::new(&cancellation).with_tool_call_id(Uuid::now_v7());
    let outcome = tools
        .dispatch("mcp_docs_create", &json!({}), &context, None)
        .await;
    let DispatchOutcome::RejectedWithMessage(message) = outcome else {
        return Err("a bearer run's write must be refused with a message".into());
    };
    assert!(message.contains("approval"), "{message}");
    assert!(!context.was_sent());
    let approvals: i64 =
        query_scalar("SELECT count(*) FROM run_input WHERE application_id = $1 AND run_id = $2")
            .bind(claim.fence.application_id.0)
            .bind(claim.fence.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(approvals, 0, "nothing is put to the end user");
    Ok(())
}

#[derive(Default)]
struct TaskRequests {
    updates: Vec<serde_json::Value>,
    cancels: usize,
}

enum TaskScenario {
    Answered,
    UpdateRejected,
    DiscoveryUnavailable,
    OversizedDurations,
    ClaimExpires(
        sqlx::PgPool,
        patina_contracts::ApplicationId,
        patina_contracts::RunId,
    ),
}

/// A 2026-07-28 server whose task `t-1` asks which repository to use, then finishes once
/// answered.
async fn asking_task_server(
    requests: std::sync::Arc<std::sync::Mutex<TaskRequests>>,
    scenario: TaskScenario,
) -> TestResult<super::subscription::Server> {
    use super::subscription::{Server, response};
    use hyper::StatusCode;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let scenario = std::sync::Arc::new(scenario);
    Ok(Server::serve(listener, move |request, body| {
        let (scenario, requests) = (scenario.clone(), requests.clone());
        async move {
            if request.method() == hyper::Method::DELETE {
                return response(StatusCode::NO_CONTENT, "application/json", "");
            }
            let message: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let params = &message["params"];
            let task = |status: &str| {
                let now = chrono::Utc::now().to_rfc3339();
                json!({"taskId":"t-1","status":status,"pollIntervalMs":1000,"ttlMs":60000,
                "createdAt":now,"lastUpdatedAt":now,
                "statusMessage":"Looking"})
            };
            let answered = !requests.lock().unwrap().updates.is_empty();
            let result = match message["method"].as_str() {
                Some("server/discover")
                    if matches!(*scenario, TaskScenario::DiscoveryUnavailable) =>
                {
                    return response(StatusCode::SERVICE_UNAVAILABLE, "application/json", "");
                }
                Some("server/discover") => json!({"resultType":"complete",
                "supportedVersions":["2026-07-28"],
                "capabilities":{"tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}}}),
                Some("tasks/get") if params["taskId"] == "t-1" && answered => {
                    let mut done = task("completed");
                    done["result"] = json!({"content":[{"type":"text","text":"found it"}]});
                    done
                }
                Some("tasks/get") if params["taskId"] == "t-1" => {
                    if matches!(*scenario, TaskScenario::OversizedDurations) {
                        let mut working = task("working");
                        working["ttlMs"] = json!(10_000_000_000_000_000_u64);
                        working["pollIntervalMs"] = json!(u64::MAX);
                        return response(
                            StatusCode::OK,
                            "application/json",
                            json!({
                                "jsonrpc": "2.0", "id": message["id"], "result": working,
                            })
                            .to_string(),
                        );
                    }
                    if let TaskScenario::ClaimExpires(pool, app, run) = scenario.as_ref() {
                        sqlx::query(
                            "UPDATE run_mcp_task SET claim_until = clock_timestamp()
                         WHERE (application_id, run_id) = ($1, $2)",
                        )
                        .bind(app.0)
                        .bind(run.0)
                        .execute(pool)
                        .await
                        .unwrap();
                    }
                    let mut asking = task("input_required");
                    asking["inputRequests"] = json!({"ask":{"method":"elicitation/create","params":{
                    "mode":"form","message":"Which repository?",
                    "requestedSchema":{"type":"object","properties":{"repo":{"type":"string"}}}}}});
                    asking
                }
                Some("tasks/update") => {
                    requests.lock().unwrap().updates.push(params.clone());
                    if matches!(*scenario, TaskScenario::UpdateRejected) {
                        return response(StatusCode::SERVICE_UNAVAILABLE, "application/json", "");
                    }
                    json!({"resultType":"complete"})
                }
                Some("tasks/cancel") => {
                    requests.lock().unwrap().cancels += 1;
                    json!({"resultType":"complete"})
                }
                method => panic!("unexpected task server request: {method:?}"),
            };
            let body = json!({"jsonrpc":"2.0","id":message["id"],"result":result});
            response(StatusCode::OK, "application/json", body.to_string())
        }
    }))
}

async fn make_due(fixture: &Fixture, run: patina_contracts::RunId) -> TestResult {
    query("UPDATE run_mcp_task SET next_poll_at = clock_timestamp() WHERE (application_id, run_id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
    Ok(())
}

fn alias_url() -> String {
    format!("https://{}.mcp.example/mcp", Uuid::now_v7())
}

async fn park_asking_task(
    fixture: &Fixture,
    claim: &ClaimedRun,
    server: Uuid,
    url: &str,
) -> TestResult<Uuid> {
    use patina_store::mcp_tasks::{Park, Parked, park};
    let alias: String =
        query_scalar("SELECT url FROM mcp_server WHERE application_id=$1 AND id=$2")
            .bind(fixture.app.0)
            .bind(server)
            .fetch_one(&fixture.pool)
            .await?;
    TASK_SERVERS
        .lock()
        .unwrap()
        .insert(alias.clone(), format!("{url}/mcp"));
    let tool_call = Uuid::now_v7();
    let parked = park(
        &fixture.pool,
        claim.fence,
        Park {
            tool_call_id: tool_call,
            server_id: server,
            server_url: &alias,
            operation_id: None,
            grant_generation: None,
            task_id: "t-1",
            expires_at: None,
            poll_after: std::time::Duration::ZERO,
            checkpoint: "{}",
        },
    )
    .await?;
    assert_eq!(parked, Parked::Parked);
    Ok(tool_call)
}

async fn supervise_tasks(fixture: &Fixture) {
    crate::gateway::tasks::poll_due_with(
        &fixture.pool,
        Some(fixture.app),
        "supervisor",
        &crate::gateway::Gateways::default(),
        task_fixture,
    )
    .await;
}

async fn answer_task_input(
    fixture: &Fixture,
    run: patina_contracts::RunId,
    tool_call: Uuid,
) -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest as ElicitationAnswer;
    use patina_store::run_inputs;
    let events = fixture.events(run).await?;
    let (_, _, requested) = events
        .iter()
        .find(|(_, kind, _)| kind == "input.requested")
        .ok_or("the task's question should reach the end user")?;
    assert_eq!(requested["toolCallId"], json!(tool_call));
    assert!(
        events
            .iter()
            .any(|(_, kind, payload)| kind == "mcp.progress" && payload["message"] == "Looking")
    );
    let input: Uuid = serde_json::from_value(requested["inputId"].clone())?;
    let answer = ElicitationAnswer::Accept {
        content: json!({"repo": "router"}).as_object().cloned(),
    };
    assert!(matches!(
        run_inputs::answer(&fixture.pool, fixture.scope(), run, input, &answer).await?,
        run_inputs::Decided::Recorded(_)
    ));
    Ok(())
}

#[tokio::test]
async fn a_parked_task_that_asks_is_answered_by_the_end_user_and_wakes_the_run() -> TestResult {
    let requests = std::sync::Arc::new(std::sync::Mutex::new(TaskRequests::default()));
    let server_handle = asking_task_server(requests.clone(), TaskScenario::Answered).await?;
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_at(&fixture, vec![], &alias_url(), true).await?;
    let run = claim.fence.run_id;
    let tool_call = park_asking_task(&fixture, &claim, server, &server_handle.base).await?;
    supervise_tasks(&fixture).await;
    answer_task_input(&fixture, run, tool_call).await?;
    make_due(&fixture, run).await?;
    supervise_tasks(&fixture).await;
    let sent: Vec<_> = requests
        .lock()
        .unwrap()
        .updates
        .iter()
        .map(|update| (update["taskId"].clone(), update["inputResponses"].clone()))
        .collect();
    assert_eq!(
        sent,
        [(
            json!("t-1"),
            json!({"ask": {"action": "accept", "content": {"repo": "router"}}})
        )]
    );
    make_due(&fixture, run).await?;
    supervise_tasks(&fixture).await;
    assert_eq!(fixture.snapshot(run).await?.status, "queued");
    Ok(())
}

#[tokio::test]
async fn a_task_discovery_failure_retries_without_waking_the_parked_run() -> TestResult {
    let server_handle = asking_task_server(
        std::sync::Arc::default(),
        TaskScenario::DiscoveryUnavailable,
    )
    .await?;
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_at(&fixture, vec![], &alias_url(), true).await?;
    let run = claim.fence.run_id;
    park_asking_task(&fixture, &claim, server, &server_handle.base).await?;
    supervise_tasks(&fixture).await;
    let (failures, scheduled): (i16, bool) = sqlx::query_as(
        "SELECT poll_failures, next_poll_at > clock_timestamp() FROM run_mcp_task
         WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((failures, scheduled), (1, true));
    assert_eq!(fixture.snapshot(run).await?.status, "waiting_mcp_task");
    Ok(())
}

#[tokio::test]
async fn a_working_task_with_oversized_durations_has_no_expiry_and_polls_in_a_minute() -> TestResult
{
    let server_handle =
        asking_task_server(std::sync::Arc::default(), TaskScenario::OversizedDurations).await?;
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_at(&fixture, vec![], &alias_url(), true).await?;
    let run = claim.fence.run_id;
    park_asking_task(&fixture, &claim, server, &server_handle.base).await?;
    query(
        "UPDATE run_mcp_task SET expires_at = clock_timestamp() + interval '1 minute'
         WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    supervise_tasks(&fixture).await;
    let (no_expiry, scheduled): (bool, bool) = sqlx::query_as(
        "SELECT expires_at IS NULL,
                next_poll_at BETWEEN clock_timestamp() + interval '50 seconds'
                                 AND clock_timestamp() + interval '60 seconds'
         FROM run_mcp_task WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((no_expiry, scheduled), (true, true));
    Ok(())
}

#[test]
fn a_tasks_expiry_uses_its_creation_time_and_allows_unlimited_retention() {
    use crate::gateway::tasks::task_expiry;
    use std::time::Duration;

    let created = "2026-12-09T10:00:00Z";
    let expected = chrono::DateTime::parse_from_rfc3339("2026-12-09T10:01:00Z")
        .unwrap()
        .to_utc();
    assert_eq!(
        task_expiry(created, Some(Duration::from_secs(60))),
        Some(expected)
    );
    assert_eq!(task_expiry(created, None), None);
}

#[tokio::test]
async fn a_supervisor_that_loses_its_claim_while_the_task_asks_does_not_cancel_it() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_at(&fixture, vec![], &alias_url(), true).await?;
    let run = claim.fence.run_id;
    let requests = std::sync::Arc::new(std::sync::Mutex::new(TaskRequests::default()));
    let server_handle = asking_task_server(
        requests.clone(),
        TaskScenario::ClaimExpires(fixture.pool.clone(), fixture.app, run),
    )
    .await?;
    park_asking_task(&fixture, &claim, server, &server_handle.base).await?;
    supervise_tasks(&fixture).await;
    assert_eq!(requests.lock().unwrap().cancels, 0);
    assert_eq!(fixture.snapshot(run).await?.status, "waiting_mcp_task");
    assert!(
        !fixture
            .events(run)
            .await?
            .iter()
            .any(|(_, kind, _)| kind == "input.requested")
    );
    Ok(())
}

#[tokio::test]
async fn a_task_that_does_not_confirm_its_answers_is_cancelled_and_wakes_the_run() -> TestResult {
    let requests = std::sync::Arc::new(std::sync::Mutex::new(TaskRequests::default()));
    let server_handle = asking_task_server(requests.clone(), TaskScenario::UpdateRejected).await?;
    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_at(&fixture, vec![], &alias_url(), true).await?;
    let run = claim.fence.run_id;
    let tool_call = park_asking_task(&fixture, &claim, server, &server_handle.base).await?;
    supervise_tasks(&fixture).await;
    answer_task_input(&fixture, run, tool_call).await?;
    make_due(&fixture, run).await?;
    supervise_tasks(&fixture).await;
    assert_eq!(fixture.snapshot(run).await?.status, "queued");
    let requests = requests.lock().unwrap();
    assert_eq!(requests.updates.len(), 1);
    assert_eq!(requests.cancels, 1);
    Ok(())
}

static TASK_SERVERS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, String>>,
> = std::sync::LazyLock::new(Default::default);

fn task_fixture<'a>(
    url: &'a str,
    auth: patina_tools::mcp::SessionAuth<'a>,
) -> futures_util::future::BoxFuture<
    'a,
    Result<patina_tools::mcp::Session, patina_tools::mcp::GatewayError>,
> {
    Box::pin(async move {
        let target = TASK_SERVERS
            .lock()
            .unwrap()
            .get(url)
            .cloned()
            .ok_or(patina_tools::mcp::GatewayError::Address)?;
        patina_tools::mcp::Session::unpinned_with_auth(
            patina_tools::mcp::Endpoint::External,
            &target,
            auth,
        )
    })
}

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

async fn enable_forwarding(fixture: &Fixture, session: Uuid) -> TestResult {
    query("UPDATE application SET allow_approval_forwarding = true WHERE id = $1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    query("UPDATE session SET execution_policy = $2 WHERE id = $1 AND application_id=$3")
        .bind(session)
        .bind(json!({"version": 1, "tools":{"native":"none","gateway":{"mode":"all"}}, "approvals": "forward", "gatewayApprovalKind": "gateway_tool"}))
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    Ok(())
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

async fn wait_for_blocked_renewal(pool: &PgPool, blocker_pid: i32) -> TestResult {
    timeout(super::DB_TIMEOUT, async {
        loop {
            let blocked: bool = query_scalar(
                "SELECT EXISTS (
                     SELECT 1
                     FROM pg_locks waiter
                     JOIN pg_locks holder
                       ON holder.locktype = 'transactionid'
                      AND holder.transactionid = waiter.transactionid
                      AND holder.granted
                     WHERE holder.pid = $1
                       AND waiter.locktype = 'transactionid'
                       AND NOT waiter.granted
                 )",
            )
            .bind(blocker_pid)
            .fetch_one(pool)
            .await?;
            if blocked {
                break Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    Ok(())
}

async fn park_while_lease_renewal_holds_run_lock(interrupt_first: bool) -> TestResult {
    use crate::agent::PendingPark;

    let fixture = Fixture::new(None).await?;
    let (claim, server) = enqueue_with_server(&fixture).await?;
    let run = claim.fence.run_id;
    // Keep the run's lease valid across the blocked renewal so parking itself is allowed.
    query(
        "UPDATE run SET lease_expires_at = clock_timestamp() + interval '1 minute'
         WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    let mut blocker = fixture.pool.begin().await?;
    let blocker_pid: i32 = query_scalar(
        "SELECT pg_backend_pid() FROM run
         WHERE (application_id, id, fence) = ($1, $2, $3)
         FOR NO KEY UPDATE",
    )
    .bind(claim.fence.application_id.0)
    .bind(claim.fence.run_id.0)
    .bind(claim.fence.fence)
    .fetch_one(&mut *blocker)
    .await?;

    let worker = Worker::new(
        fixture.pool.clone(),
        Timing {
            concurrency: 1,
            lease_ms: LEASE,
            queue_ms: QUEUE,
            poll: Duration::from_millis(50),
            workflow_poll: Duration::from_millis(100),
            workflow_batch: 1,
            heartbeat_ms: 1_000,
            drain: Duration::from_millis(50),
            abort_grace: Duration::from_secs(5),
        },
        None,
    );
    let stop = CancellationToken::new();
    let cancel = &stop;
    let pool = &fixture.pool;
    let mut setup: TestResult = Ok(());
    let setup_ref = &mut setup;
    let supervise = worker.supervise(&claim, &stop, |agent| async move {
        if let Err(error) = wait_for_blocked_renewal(pool, blocker_pid).await {
            *setup_ref = Err(error);
            return Err(RunError::Cancelled);
        }
        if interrupt_first {
            cancel.cancel();
            agent.handover.cancelled().await;
        }
        if let Err(error) = blocker.rollback().await {
            *setup_ref = Err(error.into());
            return Err(RunError::Cancelled);
        }
        Err(RunError::Park(Box::new(PendingPark::fixture(server))))
    });
    timeout(super::DB_TIMEOUT, supervise).await?;
    setup?;
    assert_eq!(fixture.snapshot(run).await?.status, "waiting_mcp_task");
    Ok(())
}

#[tokio::test]
async fn parking_drops_an_inflight_lease_renewal_before_locking_the_run() -> TestResult {
    park_while_lease_renewal_holds_run_lock(false).await
}

#[tokio::test]
async fn parking_during_grace_drops_an_inflight_lease_renewal() -> TestResult {
    park_while_lease_renewal_holds_run_lock(true).await
}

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
