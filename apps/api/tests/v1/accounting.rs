use patina_contracts::admin::ModelCallUsage;
use patina_store::{
    costs::{Completion, WebSearchUsage},
    execution::{
        ClaimedRun, Finished, LeaseState, RunFence, WorkerRegistration, append_run_event,
        finish_run,
    },
    ledger::{
        Outcome,
        provider::{Observation, Receipt, Settlement, settle_for_worker},
    },
    sessions::ActorScope,
    settlements::publish_pending,
    test_support::{
        claim_run,
        provider::{measure, request, send},
    },
    workflows::{SubmitWorkflowOutcome, advance_due_workflows, submit_workflow},
};

use super::{
    ACTOR, ApplicationId, Fixture, Reply, Request, StatusCode, TENANT, TestResult, Uuid, Value,
    application, call, json, prompt, query, query_scalar,
};

async fn get(fixture: &Fixture, path: &str) -> TestResult<Reply> {
    call(&fixture.router, fixture.request("GET", path), None).await
}

pub(super) async fn claim(fixture: &Fixture) -> TestResult<ClaimedRun> {
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("accounting-test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        30_000,
        120_000,
    )
    .await?
    .ok_or_else(|| "expected claimed run".into())
}

async fn metered_run(fixture: &Fixture) -> TestResult<(RunFence, Receipt)> {
    query("UPDATE profile_revision SET settings=settings||'{\"model\":\"gpt-4.1\"}' WHERE profile_id=$1")
        .bind(&fixture.profile).execute(&fixture.pool).await?;
    let session = fixture.new_session().await?;
    let accepted = fixture
        .submit(session.id("id"), "metered", "", prompt("hello"))
        .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    let run = claim(fixture).await?;
    Ok((run.fence, metered_call(fixture, run.fence, 1).await?))
}

async fn claim_workflow_run(fixture: &Fixture) -> TestResult<ClaimedRun> {
    let scope = ActorScope {
        application_id: ApplicationId(fixture.app),
        tenant_id: TENANT,
        actor_id: ACTOR,
    };
    let now = chrono::Utc::now();
    let request = serde_json::from_value(json!({
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"step","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1}}},"prompt":["Read"]}}},
        "limits":{"maxInvocations":1,"maxParallel":1},
        "deadlineAt":(now + chrono::TimeDelta::minutes(1)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    }))?;
    let SubmitWorkflowOutcome::Accepted(_) =
        submit_workflow(&fixture.pool, scope, "hidden", &request, now).await?
    else {
        return Err("expected workflow acceptance".into());
    };
    advance_due_workflows(
        &fixture.pool,
        Some(scope.application_id),
        now + chrono::TimeDelta::seconds(1),
        1,
        std::time::Duration::from_secs(1),
    )
    .await?;
    claim(fixture).await
}

#[tokio::test]
async fn public_routes_hide_workflow_owned_runs() -> TestResult {
    let fixture = Fixture::new().await?;
    let claimed = claim_workflow_run(&fixture).await?;
    let run = claimed.fence.run_id.0;
    let session = claimed.session_id.0;
    let (key, attempt): (String, Uuid) = sqlx::query_as(
        "SELECT r.idempotency_key, a.id FROM attempt a JOIN run r ON r.id = a.run_id
           WHERE r.application_id = $1 AND r.id = $2 AND a.fence = $3 AND r.workflow_id IS NOT NULL",
    )
    .bind(fixture.app)
    .bind(run)
    .bind(claimed.fence.fence)
    .fetch_one(&fixture.pool)
    .await?;
    let path = format!("/v1/runs/{run}");
    let rotation = json!({
        "expected":{"attemptId":attempt,"routerFence":claimed.fence.fence,"productFence":1,"grantGeneration":1},
        "productFence":2,"token":"workflow-test-grant"
    });
    let usage =
        json!({"service":"search","quantity":1,"unit":"request","costUsd":"0.005","runId":run});
    for (method, url, body) in [
        ("GET", path.clone(), None),
        ("GET", format!("{path}/events"), None),
        ("GET", format!("{path}/ui-stream"), None),
        ("GET", format!("{path}/gateway-grant"), None),
        ("POST", format!("{path}/gateway-grant"), Some(rotation)),
        ("POST", "/v1/usage".into(), Some(usage)),
        (
            "GET",
            format!("/v1/sessions/{session}/runs/by-idempotency-key"),
            None,
        ),
        ("POST", format!("{path}/cancel"), None),
    ] {
        let request = fixture
            .request(method, &url)
            .header("idempotency-key", &key);
        let reply = call(&fixture.router, request, body).await?;
        assert_eq!(
            reply.status,
            StatusCode::NOT_FOUND,
            "{method} {url}: {}",
            reply.json
        );
        assert_eq!(reply.json["code"], "not_found", "{method} {url}");
    }
    let reconcile = fixture
        .request("POST", &format!("/v1/sessions/{session}/runs/reconcile"))
        .header("idempotency-key", key);
    let reply = call(
        &fixture.router,
        reconcile,
        Some(json!({"digest":{"version":"limit-aware-v1","value":"0".repeat(64)}})),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.json, json!({"type":"unresolved"}));
    Ok(())
}

async fn metered_call(fixture: &Fixture, run: RunFence, step: i64) -> TestResult<Receipt> {
    let mut input = request(run, step);
    input.model = "gpt-4.1";
    input.recovery_input = Some(5);
    send(&fixture.pool, run, input).await
}

async fn record_usage(fixture: &Fixture, call: Receipt) -> TestResult {
    assert_eq!(
        measure(&fixture.pool, call, &measured_usage()).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    Ok(())
}

fn measured_usage() -> ModelCallUsage {
    ModelCallUsage {
        input_tokens: Some(5),
        output_tokens: Some(4),
        ..ModelCallUsage::default()
    }
}

#[tokio::test]
async fn late_cost_correction_does_not_duplicate_the_terminal_record() -> TestResult {
    let fixture = Fixture::new().await?;
    let (run, measured) = metered_run(&fixture).await?;
    record_usage(&fixture, measured).await?;
    let call = metered_call(&fixture, run, 2).await?;
    assert_eq!(
        settle_for_worker(
            &fixture.pool,
            call,
            Observation::Usage {
                usage: &ModelCallUsage::default(),
                search: WebSearchUsage::default(),
                estimated_output: Some(12),
                completion: Completion::default(),
                response: None,
            }
        )
        .await?,
        Outcome::Applied(Settlement { estimated: true })
    );
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;
    publish_pending(&fixture.pool, Some(ApplicationId(fixture.app)), 100).await?;
    let snapshot = get(&fixture, "/v1/settlements/snapshot").await?;
    assert_eq!(snapshot.status, StatusCode::OK, "{}", snapshot.json);
    let terminal = &snapshot.json["records"][0];
    assert_eq!(terminal["terminalStatus"], "cancelled");
    let feed_path = format!(
        "/v1/settlements?cursor={}",
        snapshot.json["feedCursor"]
            .as_str()
            .ok_or("missing cursor")?,
    );
    record_usage(&fixture, call).await?;
    assert_eq!(
        measure(&fixture.pool, call, &measured_usage()).await?,
        Outcome::Replayed(Settlement { estimated: false })
    );
    publish_pending(&fixture.pool, Some(ApplicationId(fixture.app)), 100).await?;
    let feed = get(&fixture, &feed_path).await?;
    assert_eq!(feed.status, StatusCode::OK, "{}", feed.json);
    let records = feed.json["records"]
        .as_array()
        .ok_or("missing feed records")?;
    assert!(records.is_empty());
    let (next, second_call) = metered_run(&fixture).await?;
    record_usage(&fixture, second_call).await?;
    finish_run(&fixture.pool, next, Finished::Cancelled).await?;
    publish_pending(&fixture.pool, Some(ApplicationId(fixture.app)), 100).await?;
    let fresh = get(&fixture, &feed_path).await?;
    assert_eq!(fresh.json["records"][0]["runId"], next.run_id.0.to_string());
    let paged = get(&fixture, "/v1/settlements?limit=1").await?;
    assert_eq!(paged.json["hasMore"], true);
    assert_feed_cursor_scope(&fixture, &paged, &feed_path).await?;
    Ok(())
}

#[tokio::test]
async fn late_token_usage_preserves_a_recorded_search_charge() -> TestResult {
    let fixture = Fixture::new().await?;
    let (run, first_call) = metered_run(&fixture).await?;
    record_usage(&fixture, first_call).await?;

    let model = "gpt-4.1";
    query(
        "INSERT INTO operator_model_price
             (provider, model, effective_from, uncached_input, cache_read, cache_write, output)
         VALUES ('openai', $1, clock_timestamp(), 100, 100, 100, 100)",
    )
    .bind(model)
    .execute(&fixture.pool)
    .await?;
    let call = metered_call(&fixture, run, 2).await?;
    assert_eq!(
        settle_for_worker(
            &fixture.pool,
            call,
            Observation::Usage {
                usage: &ModelCallUsage::default(),
                search: WebSearchUsage {
                    requests: Some(1),
                    grounded_prompts: None,
                },
                estimated_output: Some(6),
                completion: Completion::default(),
                response: None,
            }
        )
        .await?,
        Outcome::Applied(Settlement { estimated: true })
    );
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;
    publish_pending(&fixture.pool, Some(run.application_id), 100).await?;
    let snapshot = get(&fixture, "/v1/settlements/snapshot").await?;
    let feed_path = format!(
        "/v1/settlements?cursor={}",
        snapshot.json["feedCursor"]
            .as_str()
            .ok_or("missing feed cursor")?
    );

    record_usage(&fixture, call).await?;
    publish_pending(&fixture.pool, Some(run.application_id), 100).await?;
    let feed = get(&fixture, &feed_path).await?;
    assert_eq!(feed.status, StatusCode::OK, "{}", feed.json);
    assert_eq!(feed.json["records"], json!([]));
    let recorded: (Option<i64>, Option<i64>, bool) = sqlx::query_as(
        "SELECT output_tokens, web_search_requests::bigint, web_search_cost_usd > 0
         FROM operator_model_call WHERE (application_id, run_id, model) = ($1, $2, $3) AND execution_charge_id = $4",
    )
    .bind(fixture.app)
    .bind(run.run_id.0)
    .bind(model)
    .bind(call.id())
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(recorded, (Some(4), Some(1), true));
    Ok(())
}

#[tokio::test]
async fn per_call_accounting_keeps_the_run_usage_and_event() -> TestResult {
    let fixture = Fixture::new().await?;
    let (run, call) = metered_run(&fixture).await?;
    record_usage(&fixture, call).await?;
    let usage = json!({
        "inputTokens": 5, "outputTokens": 4,
        "observation": {
            "source": {"adapterId": "patina", "protocolRevision": "1"},
            "basis": "run_cumulative", "epoch": 0, "sourceSequence": 1,
            "finality": "final", "type": "measured", "coverage": "complete",
            "inputTotalTokens": 5, "outputTotalTokens": 4,
        },
    });
    assert!(matches!(
        append_run_event(
            &fixture.pool,
            run,
            "usage.reported",
            &json!({"usage": usage}),
        )
        .await?,
        LeaseState::Active
    ));
    let persisted: (Option<i32>, Option<i32>, Option<Value>) = sqlx::query_as(
        "SELECT r.input_tokens, r.output_tokens, e.payload -> 'usage'
         FROM run r LEFT JOIN run_event e ON (e.application_id, e.run_id) = (r.application_id, r.id)
           AND e.type = 'usage.reported'
         WHERE (r.application_id, r.id) = ($1, $2)",
    )
    .bind(fixture.app)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(persisted, (Some(5), Some(4), Some(usage)));
    Ok(())
}

#[tokio::test]
async fn per_call_accounting_concurrent_finish_records_usage_once() -> TestResult {
    let fixture = Fixture::new().await?;
    let (run, _) = metered_run(&fixture).await?;
    let mut terminal = fixture.pool.begin().await?;
    query(
        "UPDATE run SET status = 'cancelled', finished_at = clock_timestamp(),
                        lease_owner = NULL, lease_expires_at = NULL
         WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app)
    .bind(run.run_id.0)
    .execute(&mut *terminal)
    .await?;

    let mut connection = fixture.pool.acquire().await?;
    let backend: i32 = query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *connection)
        .await?;
    let finish = query(
        "UPDATE operator_model_call SET finished_at = clock_timestamp()
         WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.app)
    .bind(run.run_id.0)
    .execute(&mut *connection);
    tokio::pin!(finish);
    // Commit only after the competing UPDATE either missed the terminal state
    // or tried to serialize with the transaction that owns it.
    let waiting = tokio::time::timeout(crate::DB_TIMEOUT, async {
        loop {
            let blocked: bool = query_scalar("SELECT cardinality(pg_blocking_pids($1)) > 0")
                .bind(backend)
                .fetch_one(&fixture.pool)
                .await?;
            if blocked {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    });
    let blocked = tokio::select! {
        result = &mut finish => { result?; false }
        result = waiting => { result??; true }
    };
    terminal.commit().await?;
    if blocked {
        finish.await?;
    }
    Ok(())
}

async fn assert_feed_cursor_scope(fixture: &Fixture, first: &Reply, feed_path: &str) -> TestResult {
    let next_batch = format!(
        "/v1/settlements?cursor={}",
        first.json["nextCursor"]
            .as_str()
            .ok_or("missing next cursor")?,
    );
    let previous_batch = get(fixture, &next_batch).await?;
    assert_eq!(previous_batch.status, StatusCode::OK);
    assert!(
        !previous_batch.json["records"]
            .as_array()
            .ok_or("missing records")?
            .is_empty()
    );
    let (_, other_key) = application(&fixture.pool).await?;
    call(
        &fixture.router,
        Request::get(feed_path).header("authorization", format!("Bearer {other_key}")),
        None,
    )
    .await?
    .assert_error(
        StatusCode::GONE,
        "cursor_expired",
        "Start a new settlement snapshot.",
    );
    Ok(())
}
