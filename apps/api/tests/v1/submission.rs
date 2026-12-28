use super::*;

fn without_sample_time(mut run: Value) -> Value {
    run["resources"]["asOf"].take();
    run
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "One run compares wait, polling and idempotency lookup with recorded usage and events."
)]
async fn single_step_wait_matches_polling_and_persisted_events() -> TestResult {
    use patina_contracts::v1::{RunResult, WebCitation};
    use patina_store::{
        execution::{Finished, WorkerRegistration, append_run_event, finish_run},
        test_support::{claim_run, finish_model_call, seed_model_call},
    };

    let fixture = Fixture::new().await?;
    query("UPDATE profile_revision SET settings = settings || '{\"allowedReasoningEfforts\":[\"low\"]}'
           WHERE profile_id = $1 AND revision = 1")
        .bind(&fixture.profile).execute(&fixture.pool).await?;
    let session = fixture.agent(json!({"reasoningEffort":"low"})).await?;
    let session_id = session.id("id");
    let input = json!({"input": {"kind": "text", "text": "classify"},
        "outputSchema": {"type":"object","properties":{"private":{"type":"string"}}},
        "tools": {"webSearch":{"mode":"off"}}});
    let mut unknown = input.clone();
    unknown["retention"] = json!("none");
    let rejected = fixture.submit(session_id, "unknown", "", unknown).await?;
    assert_eq!(rejected.status, StatusCode::BAD_REQUEST);
    assert_eq!(rejected.json["code"], "invalid_request");
    let mut disallowed = input.clone();
    disallowed["reasoningEffort"] = json!("high");
    let refused = fixture
        .submit(session_id, "disallowed", "", disallowed)
        .await?;
    assert_eq!(refused.json["code"], "invalid_request");
    let key = "single-step";
    let queued = fixture
        .submit(session_id, key, "?wait=1", input.clone())
        .await?;
    assert_eq!(queued.status, StatusCode::ACCEPTED);
    let id = queued.id("runId");
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("single-step-test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let run = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        30_000,
        120_000,
    )
    .await?
    .ok_or("expected claimed run")?;
    assert_eq!(run.reasoning_effort.as_deref(), Some("low"));

    let answer = r#"{"private":"answer"}"#;
    let citation = "https://example.com/private";
    let waiting = fixture.submit(session_id, key, "?wait=5", input);
    tokio::pin!(waiting);
    let record_events = async {
        let call = seed_model_call(&fixture.pool, run.fence, "gpt-4.1", false).await?;
        finish_model_call(
            &fixture.pool,
            call,
            &patina_contracts::admin::ModelCallUsage {
                input_tokens: Some(12),
                cache_read_tokens: Some(4),
                cache_write_tokens: None,
                output_tokens: Some(6),
                reasoning_tokens: Some(2),
            },
        )
        .await?;
        append_run_event(
            &fixture.pool,
            run.fence,
            "usage.reported",
            &json!({"usage": {"inputTokens": 12, "outputTokens": 6}}),
        )
        .await?;
        append_run_event(
            &fixture.pool,
            run.fence,
            "text.delta",
            &json!({"partId":"response","delta":"answer"}),
        )
        .await?;
        append_run_event(
            &fixture.pool,
            run.fence,
            "citation",
            &json!({"partId":"response","sourceId":"citation-1","url":"https://example.com/private",
                "title":"secret","citedText":"private"}),
        )
        .await?;
        let payloads: Vec<Value> = query_scalar(
            "SELECT payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
             AND type IN ('text.delta', 'citation') ORDER BY seq",
        )
        .bind(fixture.app)
        .bind(run.fence.run_id.0)
        .fetch_all(&fixture.pool)
        .await?;
        assert_eq!(
            payloads,
            [
                json!({"partId":"response","delta":"answer"}),
                json!({"partId":"response","sourceId":"citation-1","url":citation,"title":"secret","citedText":"private"}),
            ]
        );
        TestResult::Ok(())
    };
    tokio::select! {
        biased;
        reply = &mut waiting => panic!("wait returned before completion with {}", reply?.status),
        result = tokio::time::timeout(DB_TIMEOUT, record_events) => result??,
    }
    let complete = async {
        finish_run(
            &fixture.pool,
            run.fence,
            Finished::Succeeded(RunResult::Text {
                text: answer.into(),
                citations: vec![WebCitation {
                    url: citation.into(),
                    title: None,
                    cited_text: None,
                }],
            }),
        )
        .await?;
        TestResult::Ok(())
    };
    let (terminal, finished) = tokio::join!(waiting, complete);
    finished?;
    let terminal = terminal?;
    assert_eq!(terminal.status, StatusCode::OK);
    assert_eq!(terminal.json["status"], "succeeded");
    assert_eq!(terminal.json["result"]["text"], answer);
    assert_eq!(
        terminal.json["result"]["citations"],
        json!([{"url": citation}])
    );
    assert_eq!(terminal.json["usage"]["inputTokens"], 12);
    assert_eq!(terminal.json["usage"]["outputTokens"], 6);
    assert_eq!(terminal.json["usage"]["cachedInputTokens"], 4);
    assert_eq!(terminal.json["usage"]["reasoningTokens"], 2);
    assert!(terminal.json["usage"]["costUsd"].is_string());
    let polled = call(
        &fixture.router,
        fixture.request("GET", &format!("/v1/runs/{id}")),
        None,
    )
    .await?;
    let terminal_snapshot = without_sample_time(terminal.json.clone());
    assert_eq!(without_sample_time(polled.json), terminal_snapshot);
    let lookup = call(
        &fixture.router,
        fixture
            .request(
                "GET",
                &format!("/v1/sessions/{session_id}/runs/by-idempotency-key"),
            )
            .header("idempotency-key", key),
        None,
    )
    .await?;
    assert_eq!(without_sample_time(lookup.json), terminal_snapshot);
    let run_id = id.parse::<Uuid>()?;
    let result: Value = query_scalar(
        "SELECT payload->'result' FROM run_event WHERE (application_id, run_id) = ($1, $2)
         AND type = 'run.succeeded'",
    )
    .bind(fixture.app)
    .bind(run_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(result, terminal.json["result"]);
    Ok(())
}

#[tokio::test]
async fn model_catalog_run_submission_uses_model_efforts_and_legacy_fallback() -> TestResult {
    for (policy, cases) in [
        (
            json!({"allowedReasoningEfforts": ["low"]}),
            vec![(
                "legacy",
                json!({"reasoningEffort": "low"}),
                StatusCode::ACCEPTED,
            )],
        ),
        (
            json!({"allowedReasoningEfforts": ["low"], "reasoningEffortsByModel": {"fixture": ["medium"]}}),
            vec![
                (
                    "default",
                    json!({"reasoningEffort": "low"}),
                    StatusCode::UNPROCESSABLE_ENTITY,
                ),
                (
                    "explicit-default",
                    json!({"model": "fixture", "reasoningEffort": "medium"}),
                    StatusCode::ACCEPTED,
                ),
                (
                    "fallback",
                    json!({"model": "other", "reasoningEffort": "low"}),
                    StatusCode::ACCEPTED,
                ),
                (
                    "fallback-reject",
                    json!({"model": "other", "reasoningEffort": "medium"}),
                    StatusCode::UNPROCESSABLE_ENTITY,
                ),
            ],
        ),
    ] {
        let fixture = Fixture::new().await?;
        query("UPDATE profile_revision SET settings = settings || $2 WHERE profile_id = $1")
            .bind(&fixture.profile)
            .bind(policy)
            .execute(&fixture.pool)
            .await?;
        for (key, settings, status) in cases {
            let session = fixture.agent(settings).await?;
            let response = if session.status == StatusCode::CREATED {
                fixture
                    .submit(session.id("id"), key, "", prompt("hello"))
                    .await?
            } else {
                session
            };
            assert_eq!(response.status, status, "{}", response.json);
            if status == StatusCode::UNPROCESSABLE_ENTITY {
                assert_eq!(response.json["code"], "unsupported_capability");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn submit_golden_replay_conflict_busy_and_gateway_refusal() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let session = session.id("id");
    let gateway = json!({
        "input": {"kind": "text", "text": "hello"},
        "toolGateway": {"mode": "fenced-v1", "token": "0123456789abcdef", "productFence": 1, "grantGeneration": 1}
    });
    fixture
        .submit(session, "gateway", "", gateway)
        .await?
        .assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_capability",
            "The application has no tool gateway registered.",
        );
    fixture
        .submit(
            session,
            "invalid",
            "",
            json!({ "input": { "kind": "text", "text": "hello", "extra": true } }),
        )
        .await?
        .assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The request is not valid: input.",
        );

    let response = fixture
        .submit(session, "first", "", prompt("hello"))
        .await?;
    let run_id = response.id("runId");
    assert_eq!(response.status, StatusCode::ACCEPTED, "{}", response.json);
    assert_eq!(
        stable_run(&response.json),
        json!({
            "executionPolicyVersion": "root-ledger-v2",
            "runId": run_id, "sessionId": session, "profileId": fixture.profile, "profileRevision": 1, "status": "queued"
        })
    );
    let replay = fixture
        .submit(session, "first", "", prompt("hello"))
        .await?;
    assert_eq!(replay.status, StatusCode::ACCEPTED);
    assert_eq!(stable_run(&replay.json), stable_run(&response.json));
    fixture
        .submit(session, "first", "", prompt("different"))
        .await?
        .assert_error(
            StatusCode::CONFLICT,
            "idempotency_conflict",
            "The idempotency key was already used with a different request.",
        );
    fixture
        .submit(session, "second", "", prompt("hello"))
        .await?
        .assert_session_busy(run_id);
    Ok(())
}

#[tokio::test]
async fn submit_seals_the_caller_bearer_for_a_registered_mcp_server() -> TestResult {
    const BEARER: &str = "caller-bearer-for-docs";
    let fixture = Fixture::new().await?;
    let server: Uuid = query_scalar(
        "INSERT INTO mcp_server (application_id, name, url) VALUES ($1, 'docs', 'https://mcp.example/mcp') RETURNING id",
    )
    .bind(fixture.app)
    .fetch_one(&fixture.pool)
    .await?;
    let session = fixture.new_session().await?;
    let session = session.id("id");
    let body = |server: Uuid, token: &str| {
        json!({
            "input": {"kind": "text", "text": "hello"},
            "mcpServers": [{"serverId": server, "authMode": "caller_bearer",
                            "bearer": {"token": token}, "tools": {"mode": "all"}}]
        })
    };
    fixture
        .submit(session, "unknown", "", body(Uuid::now_v7(), BEARER))
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "An MCP server in mcpServers was not found.",
        );
    let missing = json!({
        "input": {"kind": "text", "text": "hello"},
        "mcpServers": [{"serverId": server, "authMode": "caller_bearer", "tools": {"mode": "all"}}]
    });
    let missing = fixture.submit(session, "missing", "", missing).await?;
    assert_eq!(missing.status, StatusCode::BAD_REQUEST, "{}", missing.json);

    query("UPDATE application SET max_run_mcp_servers = 1 WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let mut over = body(server, BEARER);
    over["mcpServers"]
        .as_array_mut()
        .unwrap()
        .push(body(Uuid::now_v7(), BEARER)["mcpServers"][0].clone());
    fixture
        .submit(session, "too-many", "", over)
        .await?
        .assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "mcpServers exceeds this application's maxRunMcpServers limit of 1.",
        );

    let accepted = fixture
        .submit(session, "docs", "", body(server, BEARER))
        .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert!(!accepted.json.to_string().contains(BEARER));
    let run_id = Uuid::parse_str(accepted.id("runId"))?;
    let replay = fixture
        .submit(session, "docs", "", body(server, "a-rotated-bearer"))
        .await?;
    assert_eq!(replay.status, StatusCode::ACCEPTED);
    assert_eq!(stable_run(&replay.json), stable_run(&accepted.json));

    let leaked: i64 = query_scalar(
        "SELECT (SELECT count(*) FROM run r WHERE r.id = $1 AND row_to_json(r)::text LIKE '%' || $2 || '%')
              + (SELECT count(*) FROM run_mcp_server m WHERE m.run_id = $1 AND row_to_json(m)::text LIKE '%' || $2 || '%')",
    )
    .bind(run_id)
    .bind(BEARER)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(leaked, 0);
    let sealed: i64 = query_scalar(
        "SELECT count(*) FROM run_mcp_server WHERE run_id = $1 AND sealed_bearer LIKE 'v1.%'",
    )
    .bind(run_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(sealed, 1);

    query("UPDATE profile_revision SET capabilities = capabilities || '{\"tools\": false}' WHERE profile_id = $1")
        .bind(&fixture.profile)
        .execute(&fixture.pool)
        .await?;
    let toolless = fixture.new_session().await?;
    fixture
        .submit(toolless.id("id"), "toolless", "", body(server, BEARER))
        .await?
        .assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_capability",
            "The profile of this session cannot use tools.",
        );
    Ok(())
}
