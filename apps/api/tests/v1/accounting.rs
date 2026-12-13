use patina_contracts::admin::ModelCallUsage;
use patina_contracts::v1::RunResult;
use patina_store::{
    costs::{
        CallCreditEstimate, ModelCall, ModelCallId, WebSearchUsage, authorize_model_call,
        finish_model_call, finish_model_call_with_estimate, reserve_recovery_cost,
        start_model_call,
    },
    execution::{
        ClaimedRun, FinishState, Finished, LeaseState, RunFence, WorkerRegistration,
        append_run_event, claim_run, finish_run, recover_expired_runs,
    },
    sessions::ActorScope,
    settlements::publish_pending,
    workflows::{SubmitWorkflowOutcome, advance_due_workflows, submit_workflow},
};

use super::{
    ACTOR, ApplicationId, Fixture, Reply, Request, StatusCode, TENANT, TestResult, Uuid, Value,
    application, call, json, prompt, query, query_scalar, wire_time,
};

struct CreditKeys {
    allocation: String,
    accounting: String,
}

impl CreditKeys {
    async fn new(fixture: &Fixture) -> TestResult<Self> {
        let suffix = format!("{}{}", Uuid::now_v7().simple(), "a".repeat(11));
        let allocation = format!("air_allocation_{suffix}");
        let accounting = format!("air_accounting_{suffix}");
        query(
            "INSERT INTO allocation_write_key (application_id, hash, label)
             VALUES ($1, sha256(convert_to($2, 'UTF8')), 'test')",
        )
        .bind(fixture.app)
        .bind(&allocation)
        .execute(&fixture.pool)
        .await?;
        query(
            "INSERT INTO credit_write_key (application_id, tenant_id, hash)
             VALUES ($1, $2, sha256(convert_to($3, 'UTF8')))",
        )
        .bind(fixture.app)
        .bind(TENANT)
        .bind(&accounting)
        .execute(&fixture.pool)
        .await?;
        Ok(Self {
            allocation,
            accounting,
        })
    }
}

fn allocation() -> Value {
    json!({
        "revision": 1, "ceiling": 100, "maxAttemptCharge": 40,
        "inputTokenRate": 2, "outputTokenRate": 3, "declaredProviderOvershoot": 8, "revoked": false,
    })
}

async fn put(fixture: &Fixture, path: &str, key: &str, body: Value) -> TestResult<Reply> {
    call(
        &fixture.router,
        Request::put(path).header("authorization", format!("Bearer {key}")),
        Some(body),
    )
    .await
}

async fn get(fixture: &Fixture, path: &str) -> TestResult<Reply> {
    call(&fixture.router, fixture.request("GET", path), None).await
}

async fn claim(fixture: &Fixture) -> TestResult<ClaimedRun> {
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

async fn metered_run(fixture: &Fixture, keys: &CreditKeys) -> TestResult<(RunFence, ModelCallId)> {
    let response = put(
        fixture,
        &format!("/v1/workspaces/{TENANT}/allocation"),
        &keys.allocation,
        allocation(),
    )
    .await?;
    assert_eq!(response.status, StatusCode::OK);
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
        "definition":{"version":1,"root":{"kind":"agent","id":"step","profileId":fixture.profile,"prompt":["Read"]}},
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
    let keys = CreditKeys::new(&fixture).await?;
    let claimed = claim_workflow_run(&fixture).await?;
    let run = claimed.fence.run_id.0;
    let session = claimed.session_id.0;
    let (key, attempt, approval, input): (String, Uuid, Uuid, Uuid) = sqlx::query_as(
        "WITH server AS (
             INSERT INTO mcp_server (application_id, name, url) VALUES ($1, 'docs', 'https://mcp.example/mcp') RETURNING id
         ), approval AS (
             INSERT INTO run_approval (application_id,run_id,fence,kind,request_digest,expires_at)
             VALUES ($1,$2,$3,'command',$4,now() + interval '1 minute') RETURNING id
         ), input AS (
             INSERT INTO run_mcp_input (application_id,run_id,fence,id,tool_call_id,server_id,round,request_key,kind,expires_at)
             SELECT $1,$2,$3,uuidv7(),uuidv7(),id,1,'input','form',now() + interval '1 minute' FROM server RETURNING id
         ) SELECT r.idempotency_key, a.id, approval.id, input.id
           FROM attempt a JOIN run r ON r.id = a.run_id, approval, input
           WHERE r.application_id = $1 AND r.id = $2 AND a.fence = $3 AND r.workflow_id IS NOT NULL",
    )
    .bind(fixture.app)
    .bind(run)
    .bind(claimed.fence.fence)
    .bind([1_u8; 32].as_slice())
    .fetch_one(&fixture.pool)
    .await?;
    let path = format!("/v1/runs/{run}");
    let rotation = json!({
        "expected":{"attemptId":attempt,"routerFence":claimed.fence.fence,"productFence":1,"grantGeneration":1},
        "productFence":2,"token":"workflow-test-grant"
    });
    let usage =
        json!({"service":"search","quantity":1,"unit":"request","costUsd":"0.005","runId":run});
    let evidence = json!({
        "attemptId":attempt,"allocationRevision":1,"basis":"adjustment","epoch":0,
        "sourceSequence":1,"inputTokens":-8,"outputTokens":0
    });
    for (method, url, body) in [
        ("GET", path.clone(), None),
        ("GET", format!("{path}/events"), None),
        ("GET", format!("{path}/ui-stream"), None),
        ("GET", format!("{path}/accounting"), None),
        ("GET", format!("{path}/gateway-grant"), None),
        ("POST", format!("{path}/gateway-grant"), Some(rotation)),
        (
            "POST",
            format!("{path}/approvals/{approval}"),
            Some(json!({"decision":"decline"})),
        ),
        ("GET", format!("{path}/mcp-inputs/{input}"), None),
        (
            "POST",
            format!("{path}/mcp-inputs/{input}"),
            Some(json!({"action":"decline"})),
        ),
        ("POST", "/v1/usage".into(), Some(usage)),
        (
            "PUT",
            format!("/v1/workspaces/{TENANT}/runs/{run}/accounting"),
            Some(evidence),
        ),
        (
            "GET",
            format!("/v1/sessions/{session}/runs/by-idempotency-key"),
            None,
        ),
        ("POST", format!("{path}/cancel"), None),
    ] {
        let request = if method == "PUT" {
            Request::put(&url).header("authorization", format!("Bearer {}", keys.accounting))
        } else {
            fixture
                .request(method, &url)
                .header("idempotency-key", &key)
        };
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
async fn per_call_accounting_exposes_an_executing_hold() -> TestResult {
    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let (run, _) = metered_run(&fixture, &keys).await?;
    let path = format!("/v1/runs/{}/accounting", run.run_id.0);
    let running = get(&fixture, &path).await?;
    assert_eq!(running.status, StatusCode::OK, "{}", running.json);
    assert_eq!(running.json["status"], "executing");
    assert_eq!(running.json["held"], 40);
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;
    let pending = get(&fixture, &path).await?;
    assert_eq!(pending.status, StatusCode::OK, "{}", pending.json);
    assert_eq!(pending.json["status"], "pending");
    assert_eq!(pending.json["held"], 40);
    assert_eq!(
        wire_time(&pending.json, "reviewAt"),
        wire_time(&pending.json, "resetsAt")
    );
    Ok(())
}

#[tokio::test]
async fn per_call_accounting_rejects_legacy_evidence_for_already_charged_usage() -> TestResult {
    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let (run, call) = metered_run(&fixture, &keys).await?;
    finish_model_call(&fixture.pool, call, &measured_usage()).await?;
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;
    let direct_path = format!("/v1/runs/{}/accounting", run.run_id.0);
    let before = get(&fixture, &direct_path).await?;
    assert_eq!(before.json["committed"], 22);
    let evidence_path = format!("/v1/workspaces/{TENANT}/runs/{}/accounting", run.run_id.0);
    let evidence = json!({
        "attemptId": before.json["attemptId"], "allocationRevision": 1,
        "basis": "run_cumulative", "epoch": 0, "sourceSequence": 1,
        "inputTokens": 5, "outputTokens": 4, "complete": true,
    });
    put(&fixture, &evidence_path, &keys.accounting, evidence)
        .await?
        .assert_error(
            StatusCode::CONFLICT,
            "conflict",
            "The evidence conflicts with attempt accounting.",
        );
    assert_eq!(get(&fixture, &direct_path).await?.json, before.json);
    Ok(())
}

#[tokio::test]
async fn per_call_accounting_publishes_terminal_amount_and_late_correction() -> TestResult {
    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let (run, measured) = metered_run(&fixture, &keys).await?;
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
    assert_eq!(terminal["accounting"]["committed"], 62);
    let revision = terminal["accountingRevision"]
        .as_i64()
        .ok_or("missing accounting revision")?;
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
    let corrected = &records[0];
    assert_eq!(corrected["accountingRevision"], revision + 1);
    assert_eq!(corrected["accounting"]["committed"], 44);
    let direct = get(&fixture, &format!("/v1/runs/{}/accounting", run.run_id.0)).await?;
    assert_eq!(direct.json["revision"], corrected["accountingRevision"]);
    assert_eq!(
        direct.json["committed"],
        corrected["accounting"]["committed"]
    );
    Ok(())
}

#[tokio::test]
async fn late_token_usage_preserves_a_recorded_search_charge() -> TestResult {
    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let (run, first_call) = metered_run(&fixture, &keys).await?;
    finish_model_call(&fixture.pool, first_call, &measured_usage()).await?;

    let mut increased = allocation();
    increased["revision"] = json!(2);
    increased["ceiling"] = json!(1000);
    let response = put(
        &fixture,
        &format!("/v1/workspaces/{TENANT}/allocation"),
        &keys.allocation,
        increased,
    )
    .await?;
    assert_eq!(response.status, StatusCode::OK, "{}", response.json);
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
    let path = format!("/v1/runs/{}/accounting", run.run_id.0);
    let estimated = get(&fixture, &path).await?;
    assert_eq!(estimated.status, StatusCode::OK);
    assert_eq!(estimated.json["committed"], 350);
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
    let corrected = get(&fixture, &path).await?;
    assert_eq!(corrected.status, StatusCode::OK);
    assert_eq!(
        feed.json["records"][0]["accounting"]["committed"],
        corrected.json["committed"]
    );
    assert_eq!(corrected.json["committed"], 344);
    Ok(())
}

#[tokio::test]
async fn per_call_accounting_keeps_the_run_usage_and_event() -> TestResult {
    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let (run, call) = metered_run(&fixture, &keys).await?;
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
    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let (run, _) = metered_run(&fixture, &keys).await?;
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
    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let (run, _) = metered_run(&fixture, &keys).await?;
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
    let accounting = get(&fixture, &format!("/v1/runs/{}/accounting", run.run_id.0)).await?;
    assert_eq!(accounting.status, StatusCode::OK, "{}", accounting.json);
    assert_eq!(accounting.json["status"], "settled");
    assert_eq!(accounting.json["committed"], 40);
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

    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let (run, old_call) = metered_run(&fixture, &keys).await?;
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
    let accounting = get(&fixture, &format!("/v1/runs/{}/accounting", run.run_id.0)).await?;
    assert_eq!(accounting.status, StatusCode::OK, "{}", accounting.json);
    assert_eq!(accounting.json["status"], "settled");
    assert_eq!(accounting.json["committed"], 44);
    Ok(())
}

#[tokio::test]
async fn accounting_allocation_credentials_and_typescript_shapes() -> TestResult {
    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let path = format!("/v1/workspaces/{TENANT}/allocation");
    let response = put(&fixture, &path, &keys.allocation, allocation()).await?;
    assert_eq!(response.status, StatusCode::OK, "{}", response.json);
    assert_eq!(response.headers["cache-control"], "no-store");
    let mut expected = allocation();
    expected["tenantId"] = json!(TENANT);
    expected["resetsAt"] = json!(wire_time(&response.json, "resetsAt"));
    assert_eq!(response.json, expected);
    let replay = put(&fixture, &path, &keys.accounting, allocation()).await?;
    assert_eq!(replay.status, StatusCode::OK);
    assert_eq!(replay.json, expected);
    let mut conflicting = allocation();
    conflicting["inputTokenRate"] = json!(5);
    put(&fixture, &path, &keys.allocation, conflicting)
        .await?
        .assert_error(
            StatusCode::CONFLICT,
            "conflict",
            "The allocation revision conflicts with the current revision.",
        );
    for (path, key) in [
        (path.as_str(), fixture.key.as_str()),
        (
            "/v1/workspaces/tenant:other/allocation",
            keys.accounting.as_str(),
        ),
    ] {
        put(&fixture, path, key, allocation()).await?.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "A valid allocation or workspace accounting key is required.",
        );
    }
    let mut invalid = allocation();
    invalid["maxAttemptCharge"] = json!(0);
    assert_eq!(
        put(&fixture, &path, &keys.allocation, invalid)
            .await?
            .status,
        StatusCode::BAD_REQUEST,
    );
    Ok(())
}

async fn finish_with_usage(fixture: &Fixture, run_id: Uuid) -> TestResult<(Uuid, Value)> {
    let application = ApplicationId(fixture.app);
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("accounting-test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let run = claim_run(&fixture.pool, &worker, Some(application), 30_000, 120_000)
        .await?
        .ok_or("expected claimed run")?;
    assert_eq!(run.fence.run_id.0, run_id);
    let attempt: Uuid = query_scalar("SELECT id FROM attempt WHERE run_id = $1 AND fence = $2")
        .bind(run_id)
        .bind(run.fence.fence)
        .fetch_one(&fixture.pool)
        .await?;
    let executing = get(fixture, &format!("/v1/runs/{run_id}/accounting")).await?;
    assert_eq!(executing.status, StatusCode::OK);
    assert_eq!(executing.json["status"], "executing");
    assert_eq!(executing.json["attemptId"], json!(attempt));

    let ModelCall::Started(previous) =
        start_model_call(&fixture.pool, run.fence, "gpt-4.1", false).await?
    else {
        return Err("expected the old worker's call".into());
    };
    let ModelCall::Started(continued) = authorize_model_call(
        &fixture.pool,
        run.fence,
        "gpt-4.1",
        CallCreditEstimate {
            input_tokens: 12,
            output_tokens: 9,
            search_microusd: 0,
        },
    )
    .await?
    else {
        return Err("expected the new worker to continue the run".into());
    };
    assert!(!continued.credit_metered());
    assert!(!previous.credit_metered());

    let mut usage = json!({
        "inputTokens": 8, "outputTokens": 2,
        "observation": {
            "source": {"adapterId": "patina", "protocolRevision": "1"},
            "basis": "run_cumulative", "epoch": 0, "sourceSequence": 1,
            "finality": "interim", "type": "measured", "coverage": "complete",
            "inputTotalTokens": 8, "inputUncachedTokens": null, "cacheReadTokens": null,
            "cacheWriteTokens": null, "outputTotalTokens": 2, "reasoningTokens": null,
        },
    });
    assert!(matches!(
        append_run_event(
            &fixture.pool,
            run.fence,
            "usage.reported",
            &json!({"usage": usage})
        )
        .await?,
        LeaseState::Active,
    ));
    usage["inputTokens"] = json!(12);
    usage["outputTokens"] = json!(9);
    usage["observation"]["inputTotalTokens"] = json!(12);
    usage["observation"]["outputTotalTokens"] = json!(9);
    usage["observation"]["sourceSequence"] = json!(2);
    usage["observation"]["finality"] = json!("final");
    assert!(matches!(
        append_run_event(
            &fixture.pool,
            run.fence,
            "usage.reported",
            &json!({"usage": usage})
        )
        .await?,
        LeaseState::Active,
    ));
    assert_eq!(
        finish_run(
            &fixture.pool,
            run.fence,
            Finished::Succeeded(RunResult::Text {
                text: "answer".into(),
                citations: Vec::new(),
                redacted: None,
            }),
        )
        .await?,
        FinishState::Finished,
    );
    let ended: bool = query_scalar("SELECT ended_at IS NOT NULL FROM attempt WHERE id = $1")
        .bind(attempt)
        .fetch_one(&fixture.pool)
        .await?;
    assert!(ended);
    Ok((attempt, usage))
}

#[tokio::test]
async fn accounting_rust_run_holds_settles_and_reconciles_with_typescript_arithmetic() -> TestResult
{
    let fixture = Fixture::new().await?;
    let keys = CreditKeys::new(&fixture).await?;
    let app = ApplicationId(fixture.app);
    let path = format!("/v1/workspaces/{TENANT}/allocation");
    let allocation_reply = put(&fixture, &path, &keys.allocation, allocation()).await?;
    assert_eq!(allocation_reply.status, StatusCode::OK);
    let resets_at = wire_time(&allocation_reply.json, "resetsAt");
    let session = fixture.new_session().await?;
    let accepted = fixture
        .submit(session.id("id"), "settlement", "", prompt("hello"))
        .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    let run = accepted.id("runId").parse::<Uuid>()?;
    let accounting_path = format!("/v1/runs/{run}/accounting");
    let reserved = get(&fixture, &accounting_path).await?;
    assert_eq!(reserved.status, StatusCode::OK);
    assert_eq!(
        reserved.json,
        json!({
            "runId": run, "status": "reserved", "attemptId": null, "held": 40,
            "revision": 1, "allocationRevision": 1, "resetsAt": resets_at,
            "declaredProviderOvershoot": 8, "observedProviderOvershoot": "0",
            "capacity": {"state": "unblocked"},
        })
    );
    let mut lower = allocation();
    lower["revision"] = json!(2);
    lower["ceiling"] = json!(39);
    put(&fixture, &path, &keys.allocation, lower)
        .await?
        .assert_error(
            StatusCode::CONFLICT,
            "conflict",
            "The allocation is below existing workspace liability.",
        );
    let (attempt, usage) = finish_with_usage(&fixture, run).await?;
    recover_expired_runs(&fixture.pool, Some(app)).await?;

    let accounting = json!({
        "runId": run, "status": "settled", "attemptId": attempt, "committed": 40,
        "revision": 4, "allocationRevision": 1, "resetsAt": resets_at,
        "declaredProviderOvershoot": 8, "observedProviderOvershoot": "11",
    });
    let mut direct = accounting.clone();
    direct["capacity"] = json!({"state": "unblocked"});
    assert_eq!(get(&fixture, &accounting_path).await?.json, direct);

    let expected = json!({
        "type": "run_settlement", "runId": run, "tenantId": TENANT, "actorId": ACTOR,
        "workId": null, "accountingRevision": 4, "usageSequence": 1, "terminalStatus": "succeeded",
        "accounting": accounting, "usage": usage,
        "accountedUsage": {"coverage": "complete", "pricedCredits": "51"},
    });
    let snapshot = get(&fixture, "/v1/settlements/snapshot?limit=001").await?;
    assert_eq!(snapshot.status, StatusCode::OK, "{}", snapshot.json);
    assert_eq!(snapshot.headers["cache-control"], "no-store");
    assert_eq!(
        snapshot.json.as_object().ok_or("expected snapshot")?.len(),
        4
    );
    assert_eq!(snapshot.json["records"], json!([expected]));
    assert!(snapshot.json["nextCursor"].is_null());
    wire_time(&snapshot.json, "cursorExpiresAt");
    let feed_path = format!(
        "/v1/settlements?cursor={}",
        snapshot.json["feedCursor"]
            .as_str()
            .ok_or("missing feed cursor")?,
    );
    let empty = get(&fixture, &feed_path).await?;
    assert_eq!(empty.json["records"], json!([]));
    assert_eq!(empty.json["hasMore"], false);
    let paged = get(&fixture, "/v1/settlements?limit=1").await?;
    assert_eq!(paged.json["records"][0]["accounting"]["status"], "reserved");
    assert_eq!(paged.json["hasMore"], true);

    reconcile_usage(&fixture, &keys, run, attempt).await?;
    publish_pending(&fixture.pool, Some(app), 100).await?;
    let mut adjusted = expected;
    adjusted["accountingRevision"] = json!(5);
    adjusted["usageSequence"] = json!(2);
    adjusted["accounting"]["revision"] = json!(5);
    adjusted["accounting"]["committed"] = json!(35);
    adjusted["accounting"]["observedProviderOvershoot"] = json!("0");
    adjusted["accountedUsage"]["pricedCredits"] = json!("35");
    let feed = get(&fixture, &feed_path).await?;
    assert_eq!(feed.status, StatusCode::OK);
    assert_eq!(feed.json["records"], json!([adjusted]));
    assert_eq!(feed.json["hasMore"], false);
    assert_feed_cursor_scope(&fixture, &paged, &feed_path).await
}

async fn assert_feed_cursor_scope(fixture: &Fixture, first: &Reply, feed_path: &str) -> TestResult {
    let next_batch = format!(
        "/v1/settlements?cursor={}",
        first.json["nextCursor"]
            .as_str()
            .ok_or("missing next cursor")?,
    );
    let previous_batch = get(fixture, &next_batch).await?;
    assert!(
        previous_batch.json["records"]
            .as_array()
            .ok_or("expected feed records")?
            .iter()
            .all(|row| row["accountingRevision"] != 5),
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

async fn reconcile_usage(
    fixture: &Fixture,
    keys: &CreditKeys,
    run: Uuid,
    attempt: Uuid,
) -> TestResult {
    let evidence_path = format!("/v1/workspaces/{TENANT}/runs/{run}/accounting");
    let evidence = json!({
        "attemptId": attempt, "allocationRevision": 1, "basis": "adjustment",
        "epoch": 0, "sourceSequence": 1, "inputTokens": -8, "outputTokens": 0,
    });
    put(fixture, &evidence_path, &keys.allocation, evidence.clone())
        .await?
        .assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "A valid workspace accounting key is required.",
        );
    let mut wrong_attempt = evidence.clone();
    wrong_attempt["attemptId"] = json!(Uuid::now_v7());
    put(fixture, &evidence_path, &keys.accounting, wrong_attempt)
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "Attempt accounting was not found.",
        );
    for _ in 0..2 {
        assert_eq!(
            put(fixture, &evidence_path, &keys.accounting, evidence.clone())
                .await?
                .status,
            StatusCode::NO_CONTENT,
        );
    }
    let entries: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT kind, held_delta, committed_delta FROM credit_entry
         WHERE (application_id, tenant_id, run_id) = ($1, $2, $3) ORDER BY revision",
    )
    .bind(fixture.app)
    .bind(TENANT)
    .bind(run)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(
        entries,
        [
            ("reserve".into(), 40, 0),
            ("settle".into(), -40, 40),
            ("adjustment".into(), 0, -5),
        ],
    );
    let budget: (i64, i64) = sqlx::query_as(
        "SELECT held, committed FROM credit_budget
         WHERE (application_id, tenant_id, period_start) = ($1, $2, credit_period_start())",
    )
    .bind(fixture.app)
    .bind(TENANT)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(budget, (0, 35));
    Ok(())
}
