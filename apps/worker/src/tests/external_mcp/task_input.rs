use super::*;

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
