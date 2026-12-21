use std::time::Duration;

use axum::http::StatusCode;
use chrono::{TimeDelta, Utc};
use patina_contracts::ApplicationId;
use patina_store::workflows::advance_due_workflows;
use serde_json::{Value, json};
use sqlx::query;

use super::{Fixture, Reply, TestResult, application, call};

const ROOT: &str = "/v1/workflows";
const LOOKUP: &str = "/v1/workflows/by-idempotency-key";

fn definition(fixture: &Fixture) -> Value {
    json!({"definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"review","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1}}},"prompt":["Read"]}}},
           "limits":{"maxInvocations":1,"maxParallel":1},"deadlineAt":(Utc::now()+TimeDelta::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)})
}

async fn submit(fixture: &Fixture, body: Value) -> TestResult<Reply> {
    call(
        &fixture.router,
        fixture
            .request("POST", ROOT)
            .header("idempotency-key", "review"),
        Some(body),
    )
    .await
}

#[tokio::test]
async fn workflow_plan_refusal_leaves_no_work_or_hold_and_allows_key_reuse() -> TestResult {
    let f = Fixture::new().await?;
    query("UPDATE application SET root_credit_limit=100 WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
        VALUES ($1,$2,1,100,10,0,0,0,false)").bind(f.app).bind(super::TENANT).execute(&f.pool).await?;
    let mut body = definition(&f);
    body["input"] = json!([]);
    let plan = &mut body["definition"]["definition"];
    let agent = plan["root"].take();
    plan["root"] = json!({"kind":"map","id":"docs","items":{"kind":"input","path":[]},"maxItems":5,"body":agent});
    for (request, declared) in [(4, 8), (8, 4)] {
        body["limits"]["maxInvocations"] = json!(request);
        body["definition"]["definition"]["limits"] =
            json!({"maxInvocations":declared,"maxParallel":2});
        let reply = submit(&f, body.clone()).await?;
        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            reply.json
        );
        assert_eq!(reply.json["code"], "plan_limit_exceeded");
        assert_eq!(
            reply.json["details"],
            json!({"limit":"maxInvocations","bound":5,"effectiveLimit":4,"path":"/root"})
        );
    }
    let rows: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM workflow WHERE application_id=$1)
        + (SELECT count(*) FROM workflow_invocation WHERE application_id=$1)
        + (SELECT count(*) FROM workflow_event WHERE application_id=$1)
        + (SELECT count(*) FROM workflow_credit_reservation WHERE application_id=$1)",
    )
    .bind(f.app)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(rows, 0);
    body["definition"]["definition"]["limits"]["maxInvocations"] = json!(5);
    let accepted = submit(&f, body).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    Ok(())
}

#[tokio::test]
async fn unconfigured_ledger_and_unsupported_workflows_preserve_submission_keys() -> TestResult {
    let f = Fixture::new().await?;
    let session = f.new_session().await?;
    let body = definition(&f);
    let input = json!({"input":{"kind":"text","text":"hello"}});
    // Simulate an override written ahead of this deployment.
    for policy in [Some("root-ledger-v1"), None, Some("root-ledger-v2")] {
        query("UPDATE application SET execution_policy_version=$2, root_service_limit=CASE WHEN $2='root-ledger-v2' THEN 1000000 END WHERE id=$1")
            .bind(f.app)
            .bind(policy)
            .execute(&f.pool)
            .await?;
        for (ordinary, reply) in [
            f.submit(session.id("id"), "ledger", "", input.clone())
                .await?,
            submit(&f, body.clone()).await?,
        ]
        .into_iter()
        .enumerate()
        {
            if policy.is_none() || (policy == Some("root-ledger-v1") && ordinary == 0) {
                assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(reply.json["code"], "unavailable");
            } else if policy == Some("root-ledger-v1") {
                assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
                assert_eq!(reply.json["code"], "unsupported_capability");
            } else {
                assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
                assert_eq!(reply.json["executionPolicyVersion"], "root-ledger-v2");
            }
        }
    }
    let roots: i64 =
        sqlx::query_scalar("SELECT count(*) FROM execution_root WHERE application_id=$1")
            .bind(f.app)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(roots, 2);
    Ok(())
}

#[tokio::test]
async fn workflow_id_is_not_an_invocation_run_id() -> TestResult {
    let fixture = Fixture::new().await?;
    let workflow = submit(&fixture, definition(&fixture)).await?;
    let path = format!(
        "/v1/runs/{}/inputs/{}",
        workflow.id("id"),
        uuid::Uuid::now_v7()
    );
    for (decision, expected) in [
        ("unknown", StatusCode::BAD_REQUEST),
        ("approve", StatusCode::NOT_FOUND),
    ] {
        let reply = call(
            &fixture.router,
            fixture.request("POST", &path),
            Some(json!({"action":decision})),
        )
        .await?;
        assert_eq!(reply.status, expected);
        assert_eq!(reply.headers["cache-control"], "no-store");
    }
    Ok(())
}

#[tokio::test]
async fn workflow_lifecycle_replays_pages_cancels_and_deletes() -> TestResult {
    let fixture = Fixture::new().await?;
    let mut body = definition(&fixture);
    body["experimentVariantId"] = json!("review-a");
    let accepted = submit(&fixture, body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(accepted.headers["cache-control"], "no-store");
    assert_eq!(accepted.json["executionPolicyVersion"], "root-ledger-v2");
    assert_eq!(accepted.json["experimentVariantId"], "review-a");
    let path = format!("{ROOT}/{}", accepted.id("id"));
    let replay = submit(&fixture, body.clone()).await?;
    assert_eq!(replay.status, StatusCode::ACCEPTED);
    assert_eq!(replay.json, accepted.json);
    body["input"] = json!("changed");
    let conflict = submit(&fixture, body).await?;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(conflict.json["code"], "idempotency_conflict");
    let request = |method, uri: &str| {
        call(
            &fixture.router,
            fixture
                .request(method, uri)
                .header("idempotency-key", "review"),
            None,
        )
    };
    for uri in [&path, LOOKUP] {
        let snapshot = request("GET", uri).await?;
        assert_eq!(snapshot.status, StatusCode::OK);
        assert_eq!(snapshot.headers["cache-control"], "no-store");
        assert_eq!(snapshot.json, accepted.json);
    }
    let running = request("DELETE", &path).await?;
    assert_eq!(running.status, StatusCode::CONFLICT);
    assert_eq!(running.json["code"], "conflict");
    let tick = || {
        advance_due_workflows(
            &fixture.pool,
            Some(ApplicationId(fixture.app)),
            Utc::now() + TimeDelta::seconds(1),
            1,
            Duration::from_secs(1),
        )
    };
    query("UPDATE application SET execution_policy_version='fixture-v2' WHERE id=$1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(tick().await?, 1);
    let tree = request("GET", &format!("/v1/executions/{}", accepted.id("id"))).await?;
    assert_eq!(tree.status, StatusCode::OK, "{}", tree.json);
    let spans = tree.json["spans"].as_array().unwrap();
    assert_eq!(spans.len(), 2);
    let step = spans.iter().find(|s| s["name"] == "workflow_step").unwrap();
    assert_eq!(step["parentId"], accepted.json["id"]);
    assert_eq!(
        step["attributes"]["patina.execution_policy_version"],
        "root-ledger-v2"
    );
    assert_eq!(
        request(
            "GET",
            &format!("/v1/executions/{}", step["id"].as_str().unwrap())
        )
        .await?
        .status,
        StatusCode::NOT_FOUND
    );
    let invocations = request("GET", &format!("{path}/invocations?after=0&limit=1")).await?;
    assert_eq!(invocations.status, StatusCode::OK);
    assert_eq!(
        invocations.json["invocations"][0]["profileId"],
        fixture.profile
    );
    let cancel = request("POST", &format!("{path}/cancel")).await?;
    assert_eq!(cancel.status, StatusCode::OK);
    assert_eq!(cancel.json["status"], "running");
    assert_eq!(tick().await?, 1);
    let done = request("GET", &path).await?;
    assert_eq!(done.json["status"], "cancelled");
    let events = request("GET", &format!("{path}/events?after=1&limit=1")).await?;
    assert_eq!(events.status, StatusCode::OK);
    assert_eq!(events.json["events"].as_array().map(Vec::len), Some(1));
    assert_eq!(events.json["events"][0]["seq"], 2);
    for suffix in ["events?after=-1", "invocations?limit=501"] {
        let invalid = request("GET", &format!("{path}/{suffix}")).await?;
        assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
        assert_eq!(invalid.json["code"], "invalid_request");
    }
    assert_eq!(
        request("DELETE", &path).await?.status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(request("GET", LOOKUP).await?.status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn workflow_routes_hide_other_applications_tenants_and_actors() -> TestResult {
    let fixture = Fixture::new().await?;
    let accepted = submit(&fixture, definition(&fixture)).await?;
    let path = format!("{ROOT}/{}", accepted.id("id"));
    let (_, other) = application(&fixture.pool).await?;
    for (header, value) in [
        ("authorization", format!("Bearer {other}")),
        ("patina-actor", "other".into()),
        ("patina-tenant", "other".into()),
    ] {
        for (method, uri) in [
            ("GET", LOOKUP.to_owned()),
            ("GET", path.clone()),
            ("GET", format!("{path}/events")),
            ("GET", format!("{path}/invocations")),
            ("POST", format!("{path}/cancel")),
            ("DELETE", path.clone()),
        ] {
            let mut request = fixture
                .request(method, &uri)
                .header("idempotency-key", "review");
            request
                .headers_mut()
                .ok_or("invalid request")?
                .insert(header, value.parse()?);
            let response = call(&fixture.router, request, None).await?;
            assert_eq!(
                response.status,
                StatusCode::NOT_FOUND,
                "{header} {method} {uri}"
            );
            assert_eq!(response.json["code"], "not_found");
        }
    }
    Ok(())
}

#[tokio::test]
async fn workflow_rejections_do_not_consume_the_key() -> TestResult {
    let fixture = Fixture::new().await?;
    query("UPDATE application SET gateway_owns_writes=false WHERE id=$1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let mut owned = definition(&fixture);
    owned["policy"] = json!({"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"gateway"});
    submit(&fixture,owned).await?.assert_error(StatusCode::FORBIDDEN,"forbidden",
        "The execution policy asks for more than the application is allowed (gateway-owned writes).");
    let mut invalid = definition(&fixture);
    invalid["definition"]["definition"]["root"]["prompt"] = json!([{"kind":"item","path":[]}]);
    let mut expired = definition(&fixture);
    expired["deadlineAt"] = json!("2020-01-01T00:00:00Z");
    let mut gateway = definition(&fixture);
    gateway["definition"]["definition"]["root"]["gateway"] = json!(true);
    for body in [invalid, expired, gateway.clone()] {
        let rejected = submit(&fixture, body).await?;
        assert_eq!(rejected.status, StatusCode::BAD_REQUEST);
        assert_eq!(rejected.json["code"], "invalid_request");
    }
    gateway["toolGateway"] = json!({"mode":"fenced-v1","token":"gateway-fixture-only","productFence":1,"grantGeneration":1});
    let unavailable = submit(&fixture, gateway).await?;
    assert_eq!(unavailable.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(unavailable.json["code"], "unsupported_capability");
    query("UPDATE application SET root_credit_limit=100 WHERE id=$1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    query(
        "INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling, max_attempt_charge,
                                        input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
         VALUES ($1, $2, 1, 10, 10, 0, 0, 0, false)",
    )
    .bind(fixture.app)
    .bind(super::TENANT)
    .execute(&fixture.pool)
    .await?;
    let rejected = submit(&fixture, definition(&fixture)).await?;
    assert_eq!(rejected.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(rejected.json["code"], "allowance_exhausted");
    Ok(())
}

#[tokio::test]
async fn rolling_worker_upgrade_blocks_only_new_snapshots_until_dispatchers_drain() -> TestResult {
    let fixture = Fixture::new().await?;
    let body = definition(&fixture);
    let accepted = submit(&fixture, body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED);
    let next = || {
        call(
            &fixture.router,
            fixture
                .request("POST", ROOT)
                .header("idempotency-key", "new-workflow"),
            Some(body.clone()),
        )
    };
    let old = uuid::Uuid::now_v7();
    patina_store::execution::WorkerRegistration {
        instance_id: old,
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    }
    .heartbeat(&fixture.pool, 60000)
    .await?;
    query("UPDATE worker_registration SET adapters=adapters #- '{patina,catalogVersion}' WHERE instance_id=$1")
    .bind(old)
    .execute(&fixture.pool)
    .await?;
    let replay = submit(&fixture, body.clone()).await?;
    let refused = next().await?;
    let session = fixture.new_session().await?;
    query("UPDATE worker_registration SET draining=true WHERE instance_id=$1")
        .bind(old)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(replay.json, accepted.json);
    assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(refused.json["code"], "unavailable");
    assert_eq!(session.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(next().await?.status, StatusCode::ACCEPTED);
    assert_eq!(fixture.new_session().await?.status, StatusCode::CREATED);
    Ok(())
}

#[tokio::test]
async fn workflow_reads_and_replays_include_time_waiting_for_input() -> TestResult {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};

    let f = Fixture::new().await?;
    // Only legacy workflows extend deadlineAt while paused. Ledger roots keep an absolute wall deadline.
    f.pin_legacy().await?;
    let body = definition(&f);
    let accepted = submit(&f, body.clone()).await?;
    let path = format!("{ROOT}/{}", accepted.id("id"));
    let read = |uri: &str| {
        call(
            &f.router,
            f.request("GET", uri).header("idempotency-key", "review"),
            None,
        )
    };
    advance_due_workflows(
        &f.pool,
        Some(ApplicationId(f.app)),
        Utc::now() + TimeDelta::seconds(1),
        1,
        Duration::from_secs(1),
    )
    .await?;
    let run = super::accounting::claim(&f).await?;
    let wait = patina_tools::InputWait::Questions(vec![patina_contracts::v1::Question::Text {
        header: None,
        question: "Which city?".into(),
    }]);
    assert_eq!(
        park_call(
            &f.pool,
            run.fence,
            uuid::Uuid::now_v7(),
            "checkpoint",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    let invocations = read(&format!("{path}/invocations")).await?;
    let invocation = &invocations.json["invocations"][0];
    let input = invocation["pendingInputs"][0]["inputId"]
        .as_str()
        .ok_or("missing input")?;
    let run_id = invocation["runId"]
        .as_str()
        .ok_or("missing invocation run")?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let waiting = read(&path).await?;
    let deadline = |reply: &Reply| {
        serde_json::from_value::<chrono::DateTime<Utc>>(reply.json["deadlineAt"].clone())
    };
    assert!(deadline(&waiting)? > deadline(&accepted)?);
    let receipt = call(
        &f.router,
        f.request("POST", &format!("/v1/runs/{run_id}/inputs/{input}")),
        Some(json!({"action":"answer","value":"Istanbul"})),
    )
    .await?;
    assert_eq!(receipt.status, StatusCode::OK, "{}", receipt.json);
    let resumed = read(&path).await?;
    assert!(deadline(&resumed)? >= deadline(&waiting)?);
    for replay in [read(LOOKUP).await?, submit(&f, body).await?] {
        assert_eq!(deadline(&replay)?, deadline(&resumed)?);
    }
    Ok(())
}

#[tokio::test]
async fn contract_errors_for_unavailable_and_oversized_workflows() -> TestResult {
    let f = Fixture::new().await?;
    let mut body = definition(&f);
    body["definition"] = json!({"type":"catalog","id":uuid::Uuid::now_v7(),"version":1});
    let missing = submit(&f, body).await?;
    assert_eq!(missing.status, StatusCode::NOT_FOUND, "{}", missing.json);
    assert_eq!(missing.json["code"], "not_found");
    let large = submit(&f, json!({"data":"x".repeat(1024*1024)})).await?;
    assert_eq!(large.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(large.json["code"], "invalid_request");
    let doc: Value = serde_json::from_str(include_str!("../../../../openapi.json"))?;
    for status in [missing.status, large.status] {
        super::assert_error_schema(&doc["paths"][ROOT]["post"], status);
    }
    Ok(())
}

#[tokio::test]
async fn workflow_http_result_keeps_integers_beyond_javascript_precision() -> TestResult {
    let f = Fixture::new().await?;
    let mut body = definition(&f);
    body["definition"]["definition"]["root"] = json!({
        "kind":"value","id":"sum","value":{
            "kind":"add",
            "left":{"kind":"literal","value":9_007_199_254_740_991_u64},
            "right":{"kind":"literal","value":2}
        }
    });
    let accepted = submit(&f, body).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    advance_due_workflows(
        &f.pool,
        Some(ApplicationId(f.app)),
        Utc::now() + TimeDelta::seconds(1),
        1,
        Duration::from_secs(1),
    )
    .await?;
    let path = format!("{ROOT}/{}", accepted.id("id"));
    let reply = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(reply.json["status"], "succeeded", "{}", reply.json);
    assert_eq!(reply.json["result"], 9_007_199_254_740_993_u64);
    Ok(())
}

async fn spend_workflow_credit(f: &Fixture, run: patina_store::execution::RunFence) -> TestResult {
    use patina_store::{
        costs::{CallCreditEstimate, Completion, Purpose, WebSearchUsage},
        ledger::{Outcome, provider::*},
    };
    let request = Request {
        generation: Purpose::Main.generation(run, 1, ""),
        delegation: None,
        model: "fixture",
        subscription: false,
        estimate: CallCreditEstimate {
            input_tokens: 1,
            output_tokens: 1,
            search_microusd: 0,
        },
        checkpoint: b"request",
        context_remaining: None,
    };
    let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(&f.pool, run, request).await? else {
        return Err("checkpoint refused".into());
    };
    let Outcome::Applied(receipt) = authorize(&f.pool, &d).await? else {
        return Err("authorization refused".into());
    };
    assert_eq!(dispatch(&f.pool, run, receipt).await?, Outcome::Applied(()));
    let usage = patina_contracts::admin::ModelCallUsage {
        input_tokens: Some(102),
        output_tokens: Some(1),
        ..Default::default()
    };
    assert!(matches!(
        settle(
            &f.pool,
            receipt,
            Observation::Usage {
                usage: &usage,
                search: WebSearchUsage::default(),
                estimated_output: None,
                completion: Completion::default(),
                response: Some(b"answer")
            }
        )
        .await?,
        Outcome::Applied(_)
    ));
    Ok(())
}

#[tokio::test]
async fn workflow_resources_and_scoped_resume_share_a_receipt_with_admin() -> TestResult {
    use patina_store::execution::{WorkerRegistration, claim_run};
    let f = Fixture::for_model_calls().await?;
    query("UPDATE profile_revision SET settings=settings||'{\"askUser\":true}',credential_ref=NULL,deadline_ms=60000 WHERE profile_id=$1")
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
    let worker = WorkerRegistration {
        instance_id: uuid::Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60000).await?;
    query(
        "UPDATE application SET execution_policy_version='root-ledger-v2',
        root_service_limit=100,service_input_token_rate=1,service_output_token_rate=1,
        root_execution_limit_us=120000000,root_wall_limit_us=240000000,root_max_parallel=2,
        root_max_model_attempts=20,root_max_model_turns=20 WHERE id=$1",
    )
    .bind(f.app)
    .execute(&f.pool)
    .await?;
    let mut body = definition(&f);
    body["resourceLimits"] = json!({"maxParallel":1});
    let accepted = submit(&f, body).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    let root = accepted.id("id");
    assert_eq!(accepted.json["executionRootId"], root);
    assert_eq!(accepted.json["effectiveResourceLimits"]["maxParallel"], 1);
    let app = ApplicationId(f.app);
    advance_due_workflows(&f.pool, Some(app), Utc::now(), 1, Duration::ZERO).await?;
    let run = claim_run(&f.pool, &worker, Some(app), 60000, 60000)
        .await?
        .ok_or("missing step")?;
    spend_workflow_credit(&f, run.fence).await?;
    let resources = format!("/v1/executions/{root}/resources");
    let view = call(&f.router, f.request("GET", &resources), None).await?;
    assert_eq!(view.status, StatusCode::OK, "{}", view.json);
    assert_eq!(view.json["counters"]["invocation_attempts"]["consumed"], 1);
    let w = call(&f.router, f.request("GET", &format!("{ROOT}/{root}")), None).await?;
    assert_eq!(w.json["waitingOn"], "credit");
    assert_eq!(w.json["outstandingOvershoot"], 3);
    let path = format!("/v1/executions/{root}/resume");
    let post = |client: &Fixture| {
        client
            .request("POST", &path)
            .header("idempotency-key", "grant")
    };
    let grant = json!({"extraCredit":8});
    let foreign = Fixture::new().await?;
    assert_eq!(
        call(&foreign.router, post(&foreign), Some(grant.clone()))
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    let reply = call(&f.router, post(&f), Some(grant.clone())).await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
    assert_eq!(reply.json["executionRootId"], root);
    let key = "example-admin-key-for-local-tests";
    let admin =
        patina_api::router_with_admin(f.pool.clone(), Duration::from_millis(500), Some(key));
    let request = axum::http::Request::post(format!(
        "/admin/v1/applications/{}/executions/{root}/resume",
        f.app
    ))
    .header("authorization", format!("Bearer {key}"))
    .header("idempotency-key", "grant");
    let admin_receipt = call(&admin, request, Some(grant)).await?;
    assert_eq!(
        admin_receipt.status,
        StatusCode::OK,
        "{}",
        admin_receipt.json
    );
    assert_eq!(admin_receipt.json, reply.json);
    let after = call(&f.router, f.request("GET", &resources), None).await?;
    assert_eq!(after.json["resources"]["credit"]["rootAvailable"], 5);
    finish_after_provider_wait(&f, &admin, root, run.fence, &worker).await
}

async fn finish_after_provider_wait(
    f: &Fixture,
    admin: &axum::Router,
    root: &str,
    run: patina_store::execution::RunFence,
    worker: &patina_store::execution::WorkerRegistration,
) -> TestResult {
    use patina_store::{
        execution::{FinishState, Finished, claim_run, finish_run},
        limit_waits::park,
        mcp_tasks::Parked,
    };
    assert_eq!(
        park(
            &f.pool,
            run,
            patina_contracts::v1::LimitReason::ProviderCredit,
            None
        )
        .await?,
        Parked::Parked
    );
    let path = format!("/v1/runs/{}/resume", run.run_id.0);
    let body = json!({});
    let denied = call(
        &f.router,
        f.request("POST", &path)
            .header("idempotency-key", "provider"),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(denied.status, StatusCode::CONFLICT, "{}", denied.json);
    let request = axum::http::Request::post(format!("/admin{path}"))
        .header("authorization", "Bearer example-admin-key-for-local-tests")
        .header("idempotency-key", "provider");
    let granted = call(admin, request, Some(body)).await?;
    assert_eq!(granted.status, StatusCode::ACCEPTED, "{}", granted.json);
    let app = ApplicationId(f.app);
    let resumed = claim_run(&f.pool, worker, Some(app), 60000, 60000)
        .await?
        .ok_or("missing resumed step")?;
    assert_eq!(resumed.fence.run_id, run.run_id);
    let result = patina_contracts::v1::RunResult::Text {
        text: "done".into(),
        citations: vec![],
    };
    assert_eq!(
        finish_run(&f.pool, resumed.fence, Finished::Succeeded(result)).await?,
        FinishState::Finished
    );
    advance_due_workflows(&f.pool, Some(app), Utc::now(), 1, Duration::ZERO).await?;
    let final_view = call(&f.router, f.request("GET", &format!("{ROOT}/{root}")), None).await?;
    assert_eq!(
        final_view.json["status"], "succeeded",
        "{}",
        final_view.json
    );
    Ok(())
}

async fn park_called_workflow(f: &Fixture) -> TestResult<patina_store::execution::RunFence> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    f.pin_legacy().await?;
    let mut flow = definition(f)["definition"].take();
    flow["definition"]["root"]["gateway"] = json!(true);
    let caller = super::gateway_caller(f, &[flow]).await?;
    let (snapshot, pins) = patina_store::workflows::workflow_targets(&f.pool, caller)
        .await?
        .ok_or("missing workflow pin")?;
    assert_eq!(
        park_call(
            &f.pool,
            caller,
            uuid::Uuid::now_v7(),
            "checkpoint",
            Destination::Workflow {
                snapshot,
                index: 0,
                digest: pins[0]["digest"].as_str().ok_or("missing digest")?,
                input: &json!({})
            }
        )
        .await?,
        Parked::Parked
    );
    Ok(caller)
}

#[tokio::test]
async fn legacy_workflow_link_rechecks_the_child_scope() -> TestResult {
    let f = Fixture::new().await?;
    let caller = park_called_workflow(&f).await?;
    let path = format!("/v1/runs/{}", caller.run_id.0);
    let read = || call(&f.router, f.request("GET", &path), None);
    let initial = read().await?;
    let child = uuid::Uuid::parse_str(initial.id("waitingWorkflowId"))?;
    // Legacy receipts have no ledger constraint tying the two actor scopes.
    for (tenant, actor) in [("other", super::ACTOR), (super::TENANT, "other")] {
        query("UPDATE workflow SET tenant_id=$3,actor_id=$4 WHERE (application_id,id)=($1,$2)")
            .bind(f.app)
            .bind(child)
            .bind(tenant)
            .bind(actor)
            .execute(&f.pool)
            .await?;
        let parent = read().await?;
        assert_eq!(parent.json["waitReason"], "workflow");
        assert!(parent.json.get("waitingWorkflowId").is_none());
    }
    Ok(())
}

#[tokio::test]
async fn nested_approval_remains_bound_to_asking_run() -> TestResult {
    let f = Fixture::new().await?;
    let caller = park_called_workflow(&f).await?;
    advance_due_workflows(
        &f.pool,
        Some(caller.application_id),
        Utc::now() + TimeDelta::seconds(1),
        1,
        Duration::ZERO,
    )
    .await?;
    let step = super::accounting::claim(&f).await?.fence;
    let input = super::park_gateway_approval(&f, step).await?;
    let read = |path: &str| call(&f.router, f.request("GET", path), None);
    let parent = read(&format!("/v1/runs/{}", caller.run_id.0)).await?;
    assert_eq!(parent.json["waitReason"], "workflow");
    assert_eq!(parent.json["pendingInputs"], json!([]));
    let inner = parent.id("waitingWorkflowId");
    let page = read(&format!("{ROOT}/{inner}/invocations")).await?;
    let invocation = &page.json["invocations"][0];
    assert_eq!(invocation["runId"], json!(step.run_id));
    assert_eq!(invocation["pendingInputs"][0]["inputId"], json!(input));
    assert_eq!(invocation["pendingInputs"][0]["source"], "gateway");

    let key = "example-admin-key-for-local-tests";
    let admin =
        patina_api::router_with_admin(f.pool.clone(), Duration::from_millis(500), Some(key));
    let detail = |id| {
        call(
            &admin,
            axum::http::Request::get(format!("/admin/v1/runs/{id}"))
                .header("authorization", format!("Bearer {key}")),
            None,
        )
    };
    assert_eq!(
        detail(caller.run_id.0).await?.json["waitingWorkflowId"],
        inner
    );
    assert_eq!(
        detail(step.run_id.0).await?.json["workflowStep"],
        json!({"rootId":caller.run_id,"workflowId":inner,"path":invocation["path"]})
    );

    let path = |id| format!("/v1/runs/{id}/inputs/{input}");
    let approve = |id| {
        call(
            &f.router,
            f.request("POST", &path(id)),
            Some(json!({"action":"approve"})),
        )
    };
    assert_eq!(
        read(&path(caller.run_id.0)).await?.status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        approve(caller.run_id.0).await?.status,
        StatusCode::NOT_FOUND
    );
    let request = read(&path(step.run_id.0)).await?;
    assert_eq!(request.json["state"], "open");
    assert_eq!(request.json["request"]["tool"], "Cancel");
    let receipt = approve(step.run_id.0).await?;
    assert_eq!(receipt.status, StatusCode::OK, "{}", receipt.json);
    assert_eq!(receipt.json["runId"], json!(step.run_id));
    assert_eq!(receipt.json["resolution"], "approve");
    Ok(())
}
