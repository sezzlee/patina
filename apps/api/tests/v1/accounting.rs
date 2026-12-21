use patina_contracts::admin::ModelCallUsage;
use patina_store::{
    costs::{
        CallCreditEstimate, ModelCall, ModelCallId, WebSearchUsage, authorize_model_call,
        finish_model_call, finish_model_call_with_estimate, reserve_recovery_cost,
    },
    execution::{
        ClaimedRun, Finished, LeaseState, RunFence, WorkerRegistration, append_run_event,
        claim_run, finish_run,
    },
    sessions::ActorScope,
    settlements::publish_pending,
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

async fn metered_run(fixture: &Fixture) -> TestResult<(RunFence, ModelCallId)> {
    query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked) VALUES ($1,$2,1,1000,40,2,3,8,false)").bind(fixture.app).bind(TENANT).execute(&fixture.pool).await?;
    let session = fixture.new_session().await?;
    let accepted = fixture
        .submit(session.id("id"), "metered", "", prompt("hello"))
        .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    let run = claim(fixture).await?;
    Ok((run.fence, metered_call(fixture, run.fence).await?))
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

async fn metered_call(fixture: &Fixture, run: RunFence) -> TestResult<ModelCallId> {
    let ModelCall::Started(call) = authorize_model_call(
        &fixture.pool,
        run,
        "gpt-4.1",
        CallCreditEstimate {
            input_tokens: 5,
            output_tokens: 10,
            search_microusd: 0,
        },
    )
    .await?
    else {
        return Err("expected authorized call".into());
    };
    assert!(call.credit_metered());
    Ok(call)
}

fn measured_usage() -> ModelCallUsage {
    ModelCallUsage {
        input_tokens: Some(5),
        output_tokens: Some(4),
        ..ModelCallUsage::default()
    }
}

#[tokio::test]
async fn per_call_accounting_publishes_terminal_amount_and_late_correction() -> TestResult {
    let fixture = Fixture::for_model_calls().await?;
    let (run, measured) = metered_run(&fixture).await?;
    finish_model_call(&fixture.pool, measured, &measured_usage()).await?;
    let call = metered_call(&fixture, run).await?;
    reserve_recovery_cost(&fixture.pool, call, 5).await?;
    finish_model_call_with_estimate(
        &fixture.pool,
        call,
        &ModelCallUsage::default(),
        WebSearchUsage::default(),
        Some(12),
    )
    .await?;
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;
    publish_pending(&fixture.pool, Some(ApplicationId(fixture.app)), 100).await?;
    let snapshot = get(&fixture, "/v1/settlements/snapshot").await?;
    assert_eq!(snapshot.status, StatusCode::OK, "{}", snapshot.json);
    let terminal = &snapshot.json["records"][0];
    assert_eq!(terminal["terminalStatus"], "cancelled");
    assert_eq!(committed(&fixture).await?, 62);
    let feed_path = format!(
        "/v1/settlements?cursor={}",
        snapshot.json["feedCursor"]
            .as_str()
            .ok_or("missing cursor")?,
    );
    finish_model_call(&fixture.pool, call, &measured_usage()).await?;
    finish_model_call(&fixture.pool, call, &measured_usage()).await?;
    publish_pending(&fixture.pool, Some(ApplicationId(fixture.app)), 100).await?;
    let feed = get(&fixture, &feed_path).await?;
    assert_eq!(feed.status, StatusCode::OK, "{}", feed.json);
    let records = feed.json["records"]
        .as_array()
        .ok_or("missing feed records")?;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["runId"], run.run_id.0.to_string());
    assert_eq!(committed(&fixture).await?, 44);
    let paged = get(&fixture, "/v1/settlements?limit=1").await?;
    assert_eq!(paged.json["hasMore"], true);
    assert_feed_cursor_scope(&fixture, &paged, &feed_path).await?;
    Ok(())
}

#[tokio::test]
async fn late_token_usage_preserves_a_recorded_search_charge() -> TestResult {
    let fixture = Fixture::for_model_calls().await?;
    let (run, first_call) = metered_run(&fixture).await?;
    finish_model_call(&fixture.pool, first_call, &measured_usage()).await?;

    let model = format!("late-token-usage-{}", run.run_id.0);
    query(
        "INSERT INTO operator_model_price
             (provider, model, effective_from, uncached_input, cache_read, cache_write, output)
         VALUES ('openai', $1, clock_timestamp(), 100, 100, 100, 100)",
    )
    .bind(&model)
    .execute(&fixture.pool)
    .await?;
    let ModelCall::Started(call) = authorize_model_call(
        &fixture.pool,
        run,
        &model,
        CallCreditEstimate {
            input_tokens: 5,
            output_tokens: 10,
            search_microusd: 10_000,
        },
    )
    .await?
    else {
        return Err("expected an authorized search call".into());
    };
    reserve_recovery_cost(&fixture.pool, call, 5).await?;
    finish_model_call_with_estimate(
        &fixture.pool,
        call,
        &ModelCallUsage::default(),
        WebSearchUsage {
            requests: Some(1),
            grounded_prompts: None,
        },
        Some(6),
    )
    .await?;
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;
    assert_eq!(committed(&fixture).await?, 350);
    publish_pending(&fixture.pool, Some(run.application_id), 100).await?;
    let snapshot = get(&fixture, "/v1/settlements/snapshot").await?;
    let feed_path = format!(
        "/v1/settlements?cursor={}",
        snapshot.json["feedCursor"]
            .as_str()
            .ok_or("missing feed cursor")?
    );

    finish_model_call(&fixture.pool, call, &measured_usage()).await?;
    publish_pending(&fixture.pool, Some(run.application_id), 100).await?;
    let feed = get(&fixture, &feed_path).await?;
    assert_eq!(feed.status, StatusCode::OK, "{}", feed.json);
    assert_eq!(feed.json["records"][0]["runId"], run.run_id.0.to_string());
    assert_eq!(committed(&fixture).await?, 344);
    Ok(())
}

#[tokio::test]
async fn per_call_accounting_keeps_the_run_usage_and_event() -> TestResult {
    let fixture = Fixture::for_model_calls().await?;
    let (run, call) = metered_run(&fixture).await?;
    finish_model_call(&fixture.pool, call, &measured_usage()).await?;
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
async fn per_call_accounting_concurrent_finish_cannot_strand_a_hold() -> TestResult {
    let fixture = Fixture::for_model_calls().await?;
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
    let balance: (i64, i64) = sqlx::query_as(
        "SELECT held, committed FROM credit_budget
         WHERE (application_id, tenant_id) = ($1, $2)",
    )
    .bind(fixture.app)
    .bind(TENANT)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(balance, (0, 40));
    Ok(())
}

#[tokio::test]
async fn per_call_accounting_housekeeping_settles_a_stranded_finished_call() -> TestResult {
    let fixture = Fixture::for_model_calls().await?;
    let (run, _) = metered_run(&fixture).await?;
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;

    // Recreate the old race's persisted state without disabling triggers
    // for other connections.
    let mut tx = fixture.pool.begin().await?;
    query("SET LOCAL session_replication_role = replica")
        .execute(&mut *tx)
        .await?;
    query(
        "UPDATE operator_model_call SET finished_at = clock_timestamp()
         WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.app)
    .bind(run.run_id.0)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    patina_store::retention::delete_expired_runs(&fixture.pool, Some(run.application_id), 20)
        .await?;
    assert_eq!(committed(&fixture).await?, 40);
    Ok(())
}

async fn move_call_hold_to_previous_period(fixture: &Fixture, run: RunFence) -> TestResult {
    let pool = &fixture.pool;
    // Recreate a run whose first call was authorized in the previous UTC month.
    let mut rollover = pool.begin().await?;
    query(
        "INSERT INTO credit_budget (application_id, tenant_id, period_start,
                                    allocation_revision, ceiling, held, committed)
         SELECT application_id, tenant_id, (period_start - interval '1 month')::date,
                allocation_revision, ceiling, held, committed
         FROM credit_budget WHERE (application_id, tenant_id) = ($1, $2)",
    )
    .bind(fixture.app)
    .bind(TENANT)
    .execute(&mut *rollover)
    .await?;
    query(
        "WITH moved AS (
            UPDATE model_call_credit SET period_start = (period_start - interval '1 month')::date
            WHERE (application_id, run_id) = ($1, $2)
         ), moved_reservation AS (
            UPDATE credit_reservation SET period_start = (period_start - interval '1 month')::date
            WHERE (application_id, run_id) = ($1, $2)
         )
         UPDATE credit_budget SET held = 0
         WHERE (application_id, tenant_id, period_start) = ($1, $3, credit_period_start())",
    )
    .bind(fixture.app)
    .bind(run.run_id.0)
    .bind(TENANT)
    .execute(&mut *rollover)
    .await?;
    rollover.commit().await?;
    Ok(())
}

#[tokio::test]
async fn late_usage_and_housekeeping_serialize_across_credit_periods() -> TestResult {
    use patina_store::retention::delete_expired_runs;
    use std::time::Duration;

    let fixture = Fixture::for_model_calls().await?;
    let (run, old_call) = metered_run(&fixture).await?;
    let pool = &fixture.pool;
    move_call_hold_to_previous_period(&fixture, run).await?;
    let current_call = metered_call(&fixture, run).await?;
    finish_model_call(pool, current_call, &measured_usage()).await?;
    finish_run(pool, run, Finished::Cancelled).await?;

    // Seed a finished call stranded by the old terminal/finish race. Keep the
    // run locked while both repair paths reach PostgreSQL.
    let mut lock = pool.begin().await?;
    query("SET LOCAL session_replication_role = replica")
        .execute(&mut *lock)
        .await?;
    query(
        "UPDATE operator_model_call SET finished_at = clock_timestamp()
         WHERE (application_id, run_id) = ($1, $2) AND finished_at IS NULL",
    )
    .bind(fixture.app)
    .bind(run.run_id.0)
    .execute(&mut *lock)
    .await?;
    lock.commit().await?;

    let mut lock = pool.begin().await?;
    let owner: i32 = query_scalar(
        "SELECT pg_backend_pid() FROM run WHERE (application_id, id) = ($1, $2) FOR NO KEY UPDATE",
    )
    .bind(fixture.app)
    .bind(run.run_id.0)
    .fetch_one(&mut *lock)
    .await?;
    let usage = measured_usage();
    let competitors = async {
        tokio::try_join!(
            delete_expired_runs(pool, Some(run.application_id), 20),
            finish_model_call(pool, old_call, &usage),
        )
    };
    tokio::pin!(competitors);
    let waiting = tokio::time::timeout(crate::DB_TIMEOUT, async {
        loop {
            let count: i64 = query_scalar(
                "WITH RECURSIVE waiting(pid) AS (
                     SELECT $1::int UNION
                     SELECT a.pid FROM pg_stat_activity a JOIN waiting w
                       ON w.pid = ANY(pg_blocking_pids(a.pid))
                     WHERE a.datname = current_database()
                 ) SELECT count(*) FROM waiting",
            )
            .bind(owner)
            .fetch_one(pool)
            .await?;
            if count >= 3 {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    tokio::select! {
        result = &mut competitors => {
            result?;
            return Err("both repair paths completed before the run lock was released".into());
        }
        result = waiting => result??,
    }
    lock.commit().await?;
    tokio::time::timeout(crate::DB_TIMEOUT, competitors).await??;

    let buckets: Vec<(bool, i64, i64)> = sqlx::query_as(
        "SELECT period_start = credit_period_start(), held, committed FROM credit_budget
         WHERE (application_id, tenant_id) = ($1, $2) ORDER BY period_start",
    )
    .bind(fixture.app)
    .bind(TENANT)
    .fetch_all(pool)
    .await?;
    assert_eq!(buckets, [(false, 0, 22), (true, 0, 22)]);
    assert_eq!(committed(&fixture).await?, 44);
    Ok(())
}

async fn committed(f: &Fixture) -> TestResult<i64> {
    Ok(query_scalar(
        "SELECT sum(committed)::bigint FROM credit_budget WHERE application_id=$1 AND tenant_id=$2",
    )
    .bind(f.app)
    .bind(TENANT)
    .fetch_one(&f.pool)
    .await?)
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
