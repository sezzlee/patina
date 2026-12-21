use std::sync::Mutex as StdMutex;

use chrono::{SecondsFormat, TimeDelta, Utc};
use hyper::StatusCode;
use patina_contracts::v1::WorkflowStatus;
use patina_providers::provider_key::{ProviderKey, ProviderKeySealer};
use patina_store::workflows::{SubmitWorkflowOutcome, get_workflow, submit_workflow};
use tokio::time::sleep;

use super::{
    subscription::{Server, claude_stream, mock_backends, response, test_key},
    *,
};

const KEY: &str = "fixture-key-123456789";

#[derive(Debug, PartialEq)]
struct Observed {
    status: Value,
    child_failures: Vec<Option<String>>,
    report_problem_offered: Vec<bool>,
    problem_events: i64,
}

// The Claude subscription renames tools on the wire the way Claude Code does.
const WIRE_NAMES: [&str; 2] = ["report_problem", "mcp_Report_problem"];

fn offered_tool(body: &str) -> Option<&'static str> {
    let request: Value = serde_json::from_str(body).ok()?;
    let offered = request["tools"].as_array()?;
    WIRE_NAMES
        .into_iter()
        .find(|name| offered.iter().any(|tool| tool["name"] == *name))
}

fn report_problem_stream(name: &str) -> hyper::Response<http_body_util::Full<hyper::body::Bytes>> {
    tool_stream(
        name,
        &json!({"category":"missing_input","message":"No title"}),
    )
}

pub(super) fn tool_stream(
    name: &str,
    input: &Value,
) -> hyper::Response<http_body_util::Full<hyper::body::Bytes>> {
    let input = input.to_string();
    let events = [
        json!({"type": "message_start", "message": {
            "id": "msg_tool", "type": "message", "role": "assistant", "model": "claude-sonnet-4-6",
            "content": [], "usage": {
                "input_tokens": 5, "output_tokens": 0,
                "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0
            },
        }}),
        json!({"type": "content_block_start", "index": 0, "content_block":
            {"type": "tool_use", "id": "toolu_1", "name": name, "input": {}}}),
        json!({"type": "content_block_delta", "index": 0, "delta":
            {"type": "input_json_delta", "partial_json": input}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 4}}),
        json!({"type": "message_stop"}),
    ];
    let body = events
        .iter()
        .map(|event| {
            let kind = event["type"].as_str().unwrap();
            ["event: ", kind, "\ndata: ", &event.to_string(), "\n\n"].concat()
        })
        .collect::<String>();
    response(StatusCode::OK, "text/event-stream", body)
}

async fn configure(fixture: &Fixture, root: i64) -> TestResult {
    query(
        "UPDATE application SET root_max_model_attempts=$2, max_active_workflow_runs=1,
                 max_web_search='off' WHERE id=$1",
    )
    .bind(fixture.app.0)
    .bind(root)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE profile_revision SET settings = settings || '{\"model\":\"claude-sonnet-4-6\",\"sandboxMode\":\"off\"}' WHERE profile_id = $1")
        .bind(&fixture.profile.0).execute(&fixture.pool).await?;
    Ok(())
}

pub(super) async fn api_key_worker(fixture: &Fixture, server: &Server) -> TestResult<Worker> {
    let sealer = ProviderKeySealer::parse(
        "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=",
    )?;
    let name = &fixture.profile.0;
    query("UPDATE provider_key SET provider = 'anthropic', sealed_secret = $2 WHERE name = $1")
        .bind(name)
        .bind(sealer.seal(name, KEY)?)
        .execute(&fixture.pool)
        .await?;
    let key = ProviderKey::parse(
        "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT",
    )?;
    Ok(fixture
        .worker_with_key(Some(key))
        .with_api_key_test_host(server.base.clone()))
}

async fn subscription_worker(fixture: &Fixture, server: &Server) -> TestResult<Worker> {
    let key = test_key()?;
    let name = &fixture.profile.0;
    let expires = Utc::now() + TimeDelta::hours(1);
    let sign_in =
        json!({"access_token":"fake-access","refresh_token":"fake-refresh","expires_at":expires});
    query(
        "INSERT INTO subscription_account
            (name, provider, status, sealed_auth, access_expires_at, provider_account_id, refreshed_at)
         VALUES ($1, 'claude', 'active', $2, $3, 'fake-account', clock_timestamp())",
    )
    .bind(name)
    .bind(key.seal(name, sign_in.to_string().as_bytes())?)
    .bind(expires)
    .execute(&fixture.pool)
    .await?;
    Ok(fixture
        .worker()
        .with_subscription(key, mock_backends(server)))
}

async fn recording_server(captured: Arc<StdMutex<Vec<String>>>) -> Server {
    Server::start(move |request, body| {
        assert_eq!(request.uri().path(), "/v1/messages");
        let mut bodies = captured.lock().unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        let first = bodies.is_empty();
        let tool = offered_tool(&text);
        bodies.push(text);
        match tool {
            Some(name) if first => report_problem_stream(name),
            _ => claude_stream(),
        }
    })
    .await
}

async fn run_workflow(subscription: bool, root: i64) -> TestResult<Observed> {
    let fixture = Fixture::new(subscription.then_some("claude:")).await?;
    configure(&fixture, root).await?;
    let bodies = Arc::new(StdMutex::new(Vec::new()));
    let server = recording_server(Arc::clone(&bodies)).await;
    let worker = if subscription {
        subscription_worker(&fixture, &server).await?
    } else {
        api_key_worker(&fixture, &server).await?
    };

    let now = Utc::now();
    let request = serde_json::from_value(json!({
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"review","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}},"prompt":["Review"]}}},
        "limits":{"maxInvocations":1,"maxParallel":1,"maxAttempts":2},
        "deadlineAt":(now + TimeDelta::minutes(1)).to_rfc3339_opts(SecondsFormat::Millis, true)
    }))?;
    let SubmitWorkflowOutcome::Accepted(workflow) =
        submit_workflow(&fixture.pool, fixture.scope(), "parity", &request, now).await?
    else {
        return Err("workflow not accepted".into());
    };

    let stop = CancellationToken::new();
    let task = tokio::spawn(worker.for_application(fixture.app).run(stop.clone()));
    let finished = timeout(Duration::from_secs(20), async {
        if root == 1 {
            resume_after_first_call(&fixture, workflow.id, &bodies).await?;
        }
        loop {
            let snapshot = get_workflow(&fixture.pool, fixture.scope(), workflow.id)
                .await?
                .ok_or("missing workflow")?;
            if matches!(snapshot.status, WorkflowStatus::Running {}) {
                sleep(Duration::from_millis(25)).await;
            } else {
                break Ok::<_, Box<dyn Error>>(serde_json::to_value(&snapshot.status)?);
            }
        }
    })
    .await;
    stop.cancel();
    task.await??;
    let status = finished??;
    let child_failures = query_scalar(
        "SELECT failure_code FROM run WHERE application_id=$1 AND workflow_id=$2 ORDER BY id",
    )
    .bind(fixture.app.0)
    .bind(workflow.id.0)
    .fetch_all(&fixture.pool)
    .await?;

    let bodies = bodies.lock().unwrap().clone();
    let problem_events: i64 = query_scalar(
        "SELECT count(*) FROM workflow_event
         WHERE application_id=$1 AND workflow_id=$2 AND type='problem.reported'",
    )
    .bind(fixture.app.0)
    .bind(workflow.id.0)
    .fetch_one(&fixture.pool)
    .await?;
    Ok(Observed {
        status,
        child_failures,
        report_problem_offered: bodies
            .iter()
            .map(|body| offered_tool(body).is_some())
            .collect(),
        problem_events,
    })
}

async fn resume_after_first_call(
    f: &Fixture,
    workflow: patina_contracts::WorkflowId,
    bodies: &StdMutex<Vec<String>>,
) -> TestResult {
    use patina_contracts::v1::WaitReason;
    use patina_store::{
        limit_waits::{Resume, resume},
        workflows::list_workflow_invocations,
    };
    let run = loop {
        let page = list_workflow_invocations(&f.pool, f.scope(), workflow, 0, 2)
            .await?
            .ok_or("missing workflow")?;
        if let Some(step) = page.invocations.first() {
            assert!(step.failure.is_none(), "workflow failed before parking");
            if matches!(step.wait_reason, Some(WaitReason::Limit)) {
                assert_eq!(step.attempts, 1);
                break step.run_id.ok_or("missing parked run")?;
            }
        }
        sleep(Duration::from_millis(25)).await;
    };
    let wait = f.events(run).await?.pop().ok_or("missing limit event")?.2;
    assert_eq!(wait["status"], "waiting");
    assert_eq!(wait["waitReason"], "limit");
    assert_eq!(wait["limit"]["reason"], "model_calls");
    assert_eq!(bodies.lock().unwrap().len(), 1);
    let delta = patina_contracts::v1::ResumeRunRequest {
        extra_model_calls: Some(1),
        ..Default::default()
    };
    assert_eq!(
        resume(&f.pool, f.scope(), run, "more", delta).await?,
        Resume::InvalidDelta
    );
    assert_eq!(
        patina_store::limit_waits::resume_workflow_root(
            &f.pool,
            f.scope(),
            workflow,
            "more",
            delta
        )
        .await?,
        Resume::Accepted
    );
    Ok(())
}

#[tokio::test]
async fn workflow_behaves_the_same_on_an_api_key_and_a_subscription() -> TestResult {
    let api_key = run_workflow(false, 4).await?;
    let subscription = run_workflow(true, 4).await?;
    assert_eq!(
        api_key.status,
        json!({"status":"succeeded","result":"Hello"})
    );
    assert_eq!(api_key.child_failures, [None]);
    assert_eq!(api_key.report_problem_offered, [true, true]);
    assert_eq!(api_key.problem_events, 1);
    assert_eq!(api_key, subscription);
    Ok(())
}

#[tokio::test]
async fn root_attempt_cap_stops_both_credentials_before_the_same_request() -> TestResult {
    let api_key = run_workflow(false, 1).await?;
    let subscription = run_workflow(true, 1).await?;
    assert_eq!(
        api_key.status,
        json!({"status":"succeeded","result":"Hello"})
    );
    assert_eq!(api_key.report_problem_offered, [true, true]);
    assert_eq!(api_key.child_failures, [None]);

    assert_eq!(api_key, subscription);
    Ok(())
}
