#[path = "v1/accounting.rs"]
mod accounting;
mod admin;
#[path = "v1/catalog.rs"]
mod catalog;
mod events;
#[path = "v1/gateway_discovery.rs"]
mod gateway_discovery;
#[path = "v1/mcp_connections.rs"]
mod mcp_connections;
#[path = "v1/messages.rs"]
mod messages;
#[path = "v1/plans.rs"]
mod plans;
#[path = "v1/session_files.rs"]
mod session_files;
#[path = "v1/skills.rs"]
mod skills;
#[path = "v1/workflows.rs"]
mod workflows;

use std::{env, error::Error};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode},
};
use patina_api::router;
use patina_contracts::ApplicationId;
use patina_store::{connect, migrate};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use sqlx::{PgPool, query, query_scalar};
use tower::ServiceExt as _;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const TENANT: &str = "tenant:main";
const ACTOR: &str = "actor.1";
const DB_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

struct Fixture {
    router: Router,
    pool: PgPool,
    app: Uuid,
    key: String,
    profile: String,
}

impl Fixture {
    async fn new() -> TestResult<Self> {
        Self::with_profile("patina", "agent", None).await
    }

    async fn with_profile(adapter: &str, kind: &str, deadline_ms: Option<i32>) -> TestResult<Self> {
        let url = env::var("TEST_DATABASE_URL")
            .map_err(|_| "set TEST_DATABASE_URL to run PostgreSQL integration tests")?;
        let pool = connect(&url)
            .await
            .map_err(|_| "test database connection failed")?;
        migrate(&pool).await?;
        patina_store::execution::WorkerRegistration {
            instance_id: Uuid::nil(),
            slots: 1,
            provider_key_id: None,
            subscriptions_resolved: false,
        }
        .heartbeat(&pool, 120_000)
        .await?;
        let profile = format!("api-{}", Uuid::now_v7());
        let (app, key) = application(&pool).await?;
        query("INSERT INTO profile (id, display_name) VALUES ($1, 'API test')")
            .bind(&profile)
            .execute(&pool)
            .await?;
        query(
            "INSERT INTO profile_revision (
                profile_id, revision, adapter_kind, adapter, capabilities, settings, allowed_models,
                credential_ref, deadline_ms, max_output_tokens
             ) VALUES ($1, 1, $2::text::adapter_kind, $3, $4,
                       '{\"model\":\"fixture\"}', ARRAY['other'], NULL, $5, 128)",
        )
        .bind(&profile)
        .bind(kind)
        .bind(adapter)
        .bind(json!({
            "textStreaming": true, "tools": true, "approvals": false,
            "structuredOutput": true,
        }))
        .bind(deadline_ms)
        .execute(&pool)
        .await?;
        query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
            .bind(app)
            .bind(&profile)
            .execute(&pool)
            .await?;
        Ok(Self {
            router: router(pool.clone()),
            pool,
            app,
            key,
            profile,
        })
    }

    fn request(&self, method: &str, path: &str) -> axum::http::request::Builder {
        Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {}", self.key))
            .header("patina-tenant", TENANT)
            .header("patina-actor", ACTOR)
    }

    async fn new_session(&self) -> TestResult<Reply> {
        self.agent(json!({})).await
    }

    async fn agent(&self, mut definition: Value) -> TestResult<Reply> {
        definition["formatVersion"] = json!(1);
        definition["profile"] = json!({"id":self.profile,"revision":1});
        call(
            &self.router,
            self.request("POST", "/v1/sessions"),
            Some(json!({ "agent":{"type":"inline","definition":definition} })),
        )
        .await
    }

    async fn submit(
        &self,
        session: &str,
        key: &str,
        suffix: &str,
        body: Value,
    ) -> TestResult<Reply> {
        call(
            &self.router,
            self.request("POST", &format!("/v1/sessions/{session}/runs{suffix}"))
                .header("idempotency-key", key),
            Some(body),
        )
        .await
    }
}

async fn application(pool: &PgPool) -> TestResult<(Uuid, String)> {
    let name = format!("app-{}", Uuid::now_v7());
    let id: Uuid =
        query_scalar("INSERT INTO application (name, max_active_runs) VALUES ($1, 4) RETURNING id")
            .bind(&name)
            .fetch_one(pool)
            .await?;
    let key = format!("air_{name}");
    query("INSERT INTO api_key (application_id, hash, label) VALUES ($1, sha256(convert_to($2, 'UTF8')), 'api-test')")
        .bind(id).bind(&key).execute(pool).await?;
    Ok((id, key))
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    json: Value,
}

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
        costs::{ModelCall, finish_model_call, start_model_call},
        execution::{Finished, WorkerRegistration, append_run_event, claim_run, finish_run},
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
    let complete = async {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let ModelCall::Started(call) =
            start_model_call(&fixture.pool, run.fence, "gpt-4.1", false).await?
        else {
            return Err("expected model call".into());
        };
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
    let (terminal, finished) =
        tokio::join!(fixture.submit(session_id, key, "?wait=5", input), complete);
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

impl Reply {
    fn assert_error(&self, status: StatusCode, code: &str, message: &str) {
        let id = self.headers["x-request-id"].to_str().unwrap_or_default();
        assert!(Uuid::parse_str(id).is_ok());
        assert_eq!(self.status, status, "{}", self.json);
        assert_eq!(
            self.json,
            json!({ "code": code, "message": message, "requestId": id })
        );
    }

    fn assert_session_busy(&self, run: &str) {
        let id = self.headers["x-request-id"].to_str().unwrap_or_default();
        assert!(Uuid::parse_str(id).is_ok());
        assert_eq!(self.status, StatusCode::CONFLICT);
        assert_eq!(
            self.json,
            json!({"code":"session_busy","message":"The session already has an active run.","requestId":id,"runId":run})
        );
    }

    fn id(&self, field: &str) -> &str {
        let id = self.json[field].as_str().unwrap_or_default();
        assert!(Uuid::parse_str(id).is_ok());
        id
    }
}

async fn call(
    router: &Router,
    request: axum::http::request::Builder,
    body: Option<Value>,
) -> TestResult<Reply> {
    let request = if let Some(body) = body {
        request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))?
    } else {
        request.body(Body::empty())?
    };
    let response = router.clone().oneshot(request).await?;
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 16 * 1024 * 1024).await?;
    let json = if parts.status == StatusCode::NO_CONTENT {
        assert!(bytes.is_empty());
        Value::Null
    } else {
        serde_json::from_slice(&bytes)?
    };
    Ok(Reply {
        status: parts.status,
        headers: parts.headers,
        json,
    })
}

fn prompt(text: &str) -> Value {
    json!({ "input": { "kind": "text", "text": text } })
}

fn wire_time(reply: &Value, field: &str) -> String {
    let time = reply[field].as_str().unwrap_or_default();
    assert!(time.ends_with('Z'));
    assert!(chrono::DateTime::parse_from_rfc3339(time).is_ok());
    time.into()
}

#[tokio::test]
async fn health_goldens_and_real_readiness_probe() -> TestResult {
    let fixture = Fixture::new().await?;
    for path in ["/health/live", "/health/ready"] {
        let response = call(&fixture.router, Request::get(path), None).await?;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.json, json!({ "status": "ok" }));
    }
    fixture.pool.close().await;
    let response = call(&fixture.router, Request::get("/health/ready"), None).await?;
    response.assert_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "The database is not reachable.",
    );
    Ok(())
}

#[tokio::test]
async fn an_unauthenticated_body_is_refused_before_it_is_read() -> TestResult {
    let fixture = Fixture::new().await?;
    let large = prompt(&"x".repeat(2 * 1024 * 1024));
    for path in ["/v1/sessions", "/v1/unknown"] {
        let response = call(&fixture.router, Request::post(path), Some(large.clone())).await?;
        let expected = if path == "/v1/sessions" {
            StatusCode::UNAUTHORIZED
        } else {
            StatusCode::NOT_FOUND
        };
        assert_eq!(response.status, expected, "{path}: {}", response.json);
    }
    Ok(())
}

#[tokio::test]
async fn profiles_golden_and_application_authentication() -> TestResult {
    let fixture = Fixture::new().await?;
    let path = "/v1/profiles";
    for value in [None, Some("Bearer invalid"), Some("bearer invalid")] {
        let mut request = Request::get(path).header("x-request-id", "caller-id");
        if let Some(value) = value {
            request = request.header("authorization", value);
        }
        let response = call(&fixture.router, request, None).await?;
        response.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "A valid API key is required.",
        );
        assert_ne!(response.headers["x-request-id"], "caller-id");
    }

    let response = call(
        &fixture.router,
        Request::get(path).header("authorization", format!("Bearer {}", fixture.key)),
        None,
    )
    .await?;
    assert_eq!(response.status, StatusCode::OK, "{}", response.json);
    let state = &response.json["profiles"][0]["state"];
    assert!(matches!(
        state.as_str(),
        Some("configured" | "auth_required")
    ));
    assert_eq!(
        response.json,
        json!({ "profiles": [{
        "id": fixture.profile, "revision": 1, "kind": "agent", "displayName": "API test",
        "state": state, "availability": "unavailable",
        "capabilities": {
            "textStreaming": true, "imageInput": false, "tools": true, "approvals": false,
            "structuredOutput": true
        },
        "limitEnforcement": { "deadlineMs": "worker_enforced_bounded", "maxOutputTokens": "provider_enforced" },
        "models": { "default": "fixture", "allowed": ["other"] }
    }] })
    );
    let (_, key) = application(&fixture.pool).await?;
    let response = call(
        &fixture.router,
        Request::get(path).header("authorization", format!("Bearer {key}")),
        None,
    )
    .await?;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.json, json!({ "profiles": [] }));
    Ok(())
}

#[tokio::test]
async fn chatgpt_profile_rejects_requested_max_output_tokens() -> TestResult {
    let fixture = Fixture::new().await?;
    query("UPDATE application SET allow_subscription = true WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    query("UPDATE profile_revision SET credential_ref = $1 WHERE profile_id = $2")
        .bind(format!("chatgpt:{}", fixture.profile))
        .bind(&fixture.profile)
        .execute(&fixture.pool)
        .await?;
    let profiles = call(
        &fixture.router,
        fixture.request("GET", "/v1/profiles"),
        None,
    )
    .await?;
    assert_eq!(profiles.status, StatusCode::OK);
    assert_eq!(
        profiles.json["profiles"][0]["limitEnforcement"]["maxOutputTokens"],
        "unsupported"
    );
    let session = fixture.new_session().await?;
    let session = session.json["id"].as_str().ok_or("expected a session id")?;
    fixture
        .submit(
            session,
            "chatgpt-limit",
            "",
            json!({"input": {"kind": "text", "text": "hello"}, "limits": {"maxOutputTokens": 200}}),
        )
        .await?
        .assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_capability",
            "The profile cannot enforce maxOutputTokens.",
        );
    Ok(())
}

#[tokio::test]
async fn profiles_follow_live_worker_availability() -> TestResult {
    let fixture = Fixture::new().await?;
    query(
        "WITH credential AS (
             INSERT INTO provider_key (name, provider, hint, key_id, sealed_secret, updated_at)
             VALUES ($2, 'openai', 'test', $2, 'fixture', now()) RETURNING name
         )
         UPDATE profile_revision pr SET credential_ref = 'apikey:' || credential.name
         FROM application_profile ap, credential
         WHERE ap.application_id = $1 AND pr.profile_id = ap.profile_id",
    )
    .bind(fixture.app)
    .bind(&fixture.profile)
    .execute(&fixture.pool)
    .await?;
    let worker = Uuid::now_v7();
    patina_store::execution::WorkerRegistration {
        instance_id: worker,
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    }
    .heartbeat(&fixture.pool, 60000)
    .await?;
    for (credential_resolved, expected_state, expected_availability) in [
        (false, "auth_required", "unavailable"),
        (true, "healthy", "available"),
    ] {
        query(
            "UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina}',(adapters->'patina')||($2::jsonb->'patina')) WHERE instance_id=$1",
        )
        .bind(worker)
        .bind(json!({ "patina": { "credentialResolved": credential_resolved, "providerKeyId": fixture.profile } }))
        .execute(&fixture.pool)
        .await?;
        let response = call(
            &fixture.router,
            fixture.request("GET", "/v1/profiles"),
            None,
        )
        .await?;
        assert_eq!(response.status, StatusCode::OK, "{}", response.json);
        assert_eq!(response.json["profiles"][0]["state"], expected_state);
        assert_eq!(
            response.json["profiles"][0]["availability"],
            expected_availability
        );
    }
    query(
        "WITH account AS (
             INSERT INTO subscription_account (name, provider, status, sealed_auth, access_expires_at)
             VALUES ($2, 'chatgpt', 'active', 'fixture', now() + interval '1 hour') RETURNING name
         )
         UPDATE profile_revision pr SET credential_ref = 'chatgpt:' || account.name
         FROM application_profile ap, account
         WHERE ap.application_id = $1 AND pr.profile_id = ap.profile_id",
    )
    .bind(fixture.app)
    .bind(&fixture.profile)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina}',(adapters->'patina')||($2::jsonb->'patina')) WHERE instance_id=$1")
        .bind(worker)
        .bind(json!({"patina": {"subscriptionsResolved": true}}))
        .execute(&fixture.pool)
        .await?;
    let response = call(
        &fixture.router,
        fixture.request("GET", "/v1/profiles"),
        None,
    )
    .await?;
    assert_eq!(response.json["profiles"][0]["state"], "healthy");
    query("UPDATE worker_registration SET draining = true WHERE instance_id = $1")
        .bind(worker)
        .execute(&fixture.pool)
        .await?;
    let response = call(
        &fixture.router,
        fixture.request("GET", "/v1/profiles"),
        None,
    )
    .await?;
    assert_eq!(response.status, StatusCode::OK);
    let profile = &response.json["profiles"][0];
    assert_eq!(profile["availability"], "unavailable");
    assert!(matches!(
        profile["state"].as_str(),
        Some("configured" | "auth_required")
    ));
    Ok(())
}

#[tokio::test]
async fn body_parser_distinguishes_submission_and_standard_limits() -> TestResult {
    let fixture = Fixture::new().await?;
    let large = json!({ "input": { "kind": "text", "text": "x".repeat(1024 * 1024) } });
    let session = fixture.new_session().await?;
    let response = fixture
        .submit(session.id("id"), "large", "", large.clone())
        .await?;
    response.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: input.text.",
    );
    let response = call(
        &fixture.router,
        fixture.request("POST", "/v1/sessions"),
        Some(large),
    )
    .await?;
    response.assert_error(
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request",
        "The request is not valid.",
    );
    Ok(())
}

#[tokio::test]
async fn session_golden_and_strict_validation() -> TestResult {
    let fixture = Fixture::new().await?;
    let response = fixture.new_session().await?;
    assert_eq!(response.status, StatusCode::CREATED, "{}", response.json);
    assert_eq!(
        response.json,
        json!({
            "agent":{"type":"inline","digest":response.json["agent"]["digest"]},"id": response.id("id"), "profileId": fixture.profile, "profileRevision": 1,
            "tenantId": TENANT, "actorId": ACTOR, "createdAt": wire_time(&response.json, "createdAt"),
        })
    );
    let path = "/v1/sessions";
    let body = json!({ "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1}}}, "tenantId": "pretender" });
    let response = call(&fixture.router, fixture.request("POST", path), Some(body)).await?;
    response.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: request.",
    );
    let response = call(
        &fixture.router,
        Request::post(path).header("authorization", format!("Bearer {}", fixture.key)),
        Some(json!({ "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1}}} })),
    )
    .await?;
    response.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The Patina-Tenant and Patina-Actor headers are required.",
    );
    Ok(())
}

#[tokio::test]
async fn rust_box_network_requires_current_application_approval() -> TestResult {
    let fixture = Fixture::new().await?;
    query(
        "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter,
            capabilities, settings, allowed_models, credential_ref, deadline_ms, max_output_tokens)
         SELECT profile_id, 2, adapter_kind, adapter, capabilities,
            settings || '{\"sandboxMode\":\"always\"}', allowed_models, credential_ref,
            deadline_ms, max_output_tokens FROM profile_revision
         WHERE profile_id = $1 AND revision = 1",
    )
    .bind(&fixture.profile)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE application SET max_native_tools = 'full' WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let create = || {
        call(
            &fixture.router,
            fixture.request("POST", "/v1/sessions"),
            Some(json!({
                "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":2}}},
                "policy": {
                    "version": 1,
                    "tools": {"native": "full", "gateway": {"mode": "allowlist", "tools": []}},
                    "network": {"allow": ["example.com"], "packageSources": true},
                },
            })),
        )
    };
    assert_eq!(create().await?.status, StatusCode::FORBIDDEN);
    query("UPDATE application SET box_network_hosts = ARRAY['example.com'] WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(create().await?.status, StatusCode::FORBIDDEN);
    query("UPDATE application SET box_network_package_sources = true WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let session = create().await?;
    assert_eq!(session.status, StatusCode::CREATED, "{}", session.json);
    query("UPDATE application SET box_network_hosts = ARRAY[]::text[] WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let refused = fixture
        .submit(
            session.id("id"),
            "network-revoked",
            "",
            json!({"input": {"kind": "text", "text": "hello"}}),
        )
        .await?;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    assert!(refused.json.to_string().contains("box network"));
    Ok(())
}

#[tokio::test]
async fn gateway_writes_require_the_operator_envelope() -> TestResult {
    let f = Fixture::new().await?;
    let body = json!({
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
        "policy":{"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"gateway"}
    });
    let create = || {
        call(
            &f.router,
            f.request("POST", "/v1/sessions"),
            Some(body.clone()),
        )
    };
    let session = create().await?;
    assert_eq!(session.status, StatusCode::CREATED, "{}", session.json);
    query("UPDATE application SET gateway_owns_writes=false WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    create().await?.assert_error(StatusCode::FORBIDDEN,"forbidden",
        "The execution policy asks for more than the application is allowed (gateway-owned writes).");
    f.submit(session.id("id"),"revoked","",json!({"input":{"kind":"text","text":"hello"}})).await?
        .assert_error(StatusCode::FORBIDDEN,"forbidden",
        "The execution policy asks for more than the application is allowed (gateway-owned writes).");
    Ok(())
}

#[tokio::test]
async fn session_tool_ceilings_are_independently_optional_but_never_null() -> TestResult {
    let f = Fixture::new().await?;
    for (policy, expected) in [
        (json!({"version":1}), StatusCode::CREATED),
        (json!({"version":1,"tools":{}}), StatusCode::CREATED),
        (
            json!({"version":1,"tools":{"native":"none"}}),
            StatusCode::CREATED,
        ),
        (
            json!({"version":1,"tools":{"gateway":{"mode":"allowlist","tools":[]}}}),
            StatusCode::CREATED,
        ),
        (json!({"version":1,"tools":null}), StatusCode::BAD_REQUEST),
        (
            json!({"version":1,"tools":{"native":null}}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"version":1,"tools":{"gateway":null}}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"version":1,"tools":{"native":"read-only-shell"}}),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let reply = call(&f.router, f.request("POST", "/v1/sessions"), Some(json!({
            "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
            "policy":policy,
        }))).await?;
        assert_eq!(reply.status, expected, "{policy}: {}", reply.json);
    }
    Ok(())
}

#[tokio::test]
async fn create_session_allows_web_search_and_explicit_off() -> TestResult {
    let fixture = Fixture::new().await?;
    let create = |web_search: Option<Value>| {
        let mut tools = json!({"native": "none", "gateway": {"mode": "all"}});
        if let Some(web_search) = web_search {
            tools["webSearch"] = web_search;
        }
        call(
            &fixture.router,
            fixture.request("POST", "/v1/sessions"),
            Some(json!({
                "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1}}},
                "policy": {"version": 1, "tools": tools},
            })),
        )
    };

    let live = create(Some(json!({"mode": "live", "domains": ["example.com"]}))).await?;
    assert_eq!(live.status, StatusCode::CREATED, "{}", live.json);

    let explicit_off = create(Some(json!({"mode": "off"}))).await?;
    assert_eq!(
        explicit_off.status,
        StatusCode::CREATED,
        "{}",
        explicit_off.json
    );

    create(Some(json!({"mode": "off", "domains": ["example.com"]})))
        .await?
        .assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The request is not valid: policy.tools.webSearch.domains.",
        );

    query("UPDATE application SET max_web_search = 'cached' WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let refused_live = create(Some(json!({"mode": "live"}))).await?;
    assert_eq!(refused_live.status, StatusCode::FORBIDDEN);
    assert!(refused_live.json.to_string().contains("web search"));
    assert_eq!(
        create(Some(json!({"mode": "cached"}))).await?.status,
        StatusCode::CREATED
    );
    assert_eq!(create(None).await?.status, StatusCode::CREATED);

    query("UPDATE application SET max_web_search = 'off' WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let refused_cached = create(Some(json!({"mode": "cached"}))).await?;
    assert_eq!(refused_cached.status, StatusCode::FORBIDDEN);
    assert!(refused_cached.json.to_string().contains("web search"));
    assert_eq!(
        create(Some(json!({"mode": "off"}))).await?.status,
        StatusCode::CREATED
    );
    assert_eq!(fixture.new_session().await?.status, StatusCode::CREATED);
    Ok(())
}

// Resource balances and timestamps are sampled again on lookup and replay.
fn stable_run(value: &Value) -> Value {
    let mut body = value.clone();
    let id = value.get("runId").unwrap_or(&value["id"]);
    assert_eq!(value["executionRootId"], *id);
    assert_eq!(value["executionNodeId"], *id);
    assert_eq!(value["effectiveResourceLimits"]["maxDepth"], 3);
    assert_eq!(value["resources"]["spend"]["root"]["usd"], 0.0);
    for key in [
        "resources",
        "executionNodeId",
        "executionRootId",
        "effectiveResourceLimits",
    ] {
        if let Some(fields) = body.as_object_mut() {
            fields.remove(key);
        }
    }
    body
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

async fn claim_gateway_attempt(fixture: &Fixture, run_id: Uuid) -> TestResult<(i32, Uuid)> {
    let run = accounting::claim(fixture).await?;
    assert_eq!(run.fence.run_id.0, run_id);
    let fence = run.fence.fence;
    let attempt = query_scalar("SELECT id FROM attempt WHERE run_id=$1 AND fence=$2")
        .bind(run_id)
        .bind(fence)
        .fetch_one(&fixture.pool)
        .await?;
    Ok((fence, attempt))
}

#[tokio::test]
async fn gateway_grant_http_authority_and_rotation_statuses_are_scoped() -> TestResult {
    let fixture = Fixture::new().await?;
    query("UPDATE application SET tool_gateway_name = 'fixture', tool_gateway_url = 'http://10.42.0.9/mcp' WHERE id = $1")
        .bind(fixture.app).execute(&fixture.pool).await?;
    discovered_tools(&fixture, &[]).await?;
    let session = fixture.new_session().await?;
    let accepted = fixture.submit(session.id("id"), "fenced", "", json!({
        "input":{"kind":"text","text":"hello"},
        "toolGateway":{"mode":"fenced-v1","token":"0123456789abcdef","productFence":2,"grantGeneration":4}
    })).await?;
    assert_eq!(
        accepted.status,
        StatusCode::ACCEPTED,
        "set GATEWAY_GRANT_KEY_HEX for this test"
    );
    let run_id = accepted.id("runId");
    let path = format!("/v1/runs/{run_id}/gateway-grant");
    let response = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert_eq!(response.headers["cache-control"], "no-store");
    let (fence, attempt) = claim_gateway_attempt(&fixture, Uuid::parse_str(run_id)?).await?;
    let response = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.headers["cache-control"], "no-store");
    assert_eq!(
        response.json,
        json!({"runId":run_id,"attemptId":attempt,
        "routerFence":fence,"productFence":2,"grantGeneration":4})
    );
    let rotation = json!({
        "expected":{"attemptId":attempt,"routerFence":fence,"productFence":2,"grantGeneration":4},
        "productFence":3,"token":"0123456789abcdef-new"
    });
    for status in [StatusCode::OK, StatusCode::CONFLICT] {
        let response = call(
            &fixture.router,
            fixture.request("POST", &path),
            Some(rotation.clone()),
        )
        .await?;
        assert_eq!(response.status, status);
        assert_eq!(response.headers["cache-control"], "no-store");
        if status == StatusCode::OK {
            assert_eq!(
                response.json,
                json!({"runId":run_id,"attemptId":attempt,
                "routerFence":fence,"productFence":3,"grantGeneration":5})
            );
        }
    }
    let other = Fixture::new().await?;
    let response = call(&other.router, other.request("POST", &path), Some(rotation)).await?;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert_eq!(response.headers["cache-control"], "no-store");
    Ok(())
}

async fn discovered_tools(fixture: &Fixture, tools: &[(String, Value)]) -> TestResult {
    use patina_store::gateway::catalog::{
        PatchServer, pending_discovery, record_discovery, server,
    };
    let app = ApplicationId(fixture.app);
    let patch = PatchServer {
        enable_new_tools: Some(true),
        ..PatchServer::default()
    };
    server(&fixture.pool, app, patch, true).await?;
    let pending = pending_discovery(&fixture.pool, app)
        .await?
        .ok_or("missing gateway registration")?;
    assert!(
        record_discovery(
            &fixture.pool,
            app,
            pending.registration,
            pending.revision,
            Some(tools)
        )
        .await?
    );
    Ok(())
}

async fn gateway_caller(
    fixture: &Fixture,
    workflows: &[Value],
) -> TestResult<patina_store::execution::RunFence> {
    query(
        "UPDATE application SET allow_approval_forwarding = true, tool_gateway_name = 'fixture',
           tool_gateway_url = 'http://10.42.0.9/mcp' WHERE id = $1",
    )
    .bind(fixture.app)
    .execute(&fixture.pool)
    .await?;
    query(
        "UPDATE profile_revision SET deadline_ms = 60000, settings = settings || $2
         WHERE profile_id = $1 AND revision = 1",
    )
    .bind(&fixture.profile)
    .bind(json!({"toolPolicy": {"native": "none", "gateway": {"mode": "all"}}}))
    .execute(&fixture.pool)
    .await?;
    discovered_tools(fixture, &[("Cancel".into(), json!({"readOnly":false}))]).await?;
    let session = call(
        &fixture.router,
        fixture.request("POST", "/v1/sessions"),
        Some(json!({"agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1},"tools":{"workflows":workflows}}}, "policy": {
            "version": 1, "tools": {"native": "none", "gateway": {"mode": "all"}},
            "approvals": "forward", "gatewayApprovalKind": "gateway_tool"
        }})),
    )
    .await?;
    if !workflows.is_empty() {
        query("UPDATE profile_revision p SET settings=settings||jsonb_build_object(
 'callModels',jsonb_build_array(p.settings->'model'),
 'callTargets',jsonb_path_query_array(x.manifest,'$.targets[*].digest') || jsonb_path_query_array(x.manifest,'$.targets[*].targets.*.agent.digest'))
 FROM session s JOIN execution_snapshot x ON (s.application_id,s.snapshot_id)=(x.application_id,x.id)
 WHERE (s.application_id,s.id)=($1,$2) AND p.profile_id=s.profile_id AND p.revision=s.profile_revision")
 .bind(fixture.app).bind(Uuid::parse_str(session.id("id"))?).execute(&fixture.pool).await?;
    }
    let accepted = fixture
        .submit(
            session.id("id"),
            "approval",
            "",
            json!({"input":{"kind":"text","text":"hello"},
                   "toolGateway":{"mode":"fenced-v1","token":"0123456789abcdef","productFence":2,"grantGeneration":4}}),
        )
        .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED);
    let run_id = Uuid::parse_str(accepted.id("runId"))?;
    let run = accounting::claim(fixture).await?.fence;
    assert_eq!(run.run_id.0, run_id);
    Ok(run)
}

async fn park_gateway_approval(
    fixture: &Fixture,
    run: patina_store::execution::RunFence,
) -> TestResult<Uuid> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let run_id = run.run_id.0;
    query(
        "WITH server AS (SELECT application_id,registration_generation FROM mcp_server_policy WHERE application_id=$1),
          tool AS (SELECT original_name,definition FROM mcp_tool_policy WHERE application_id=$1) INSERT INTO run_mcp_catalog (application_id, run_id, registration_generation, catalog)
         SELECT application_id, $2, registration_generation, jsonb_build_array(jsonb_build_object(
            'originalName', original_name, 'effect', 'write', 'definition', definition)) FROM server, tool",
    ).bind(fixture.app).bind(run_id).execute(&fixture.pool).await?;
    let wait = patina_tools::InputWait::Write {
        catalog_arguments: None,
        server: None,
        name: "Cancel".into(),
        arguments: [1; 32],
        summary: "Cancel a test order".into(),
    };
    assert_eq!(
        park_call(
            &fixture.pool,
            run,
            Uuid::now_v7(),
            "{}",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    Ok(
        sqlx::query_scalar("SELECT id FROM run_input WHERE (application_id,run_id)=($1,$2)")
            .bind(fixture.app)
            .bind(run_id)
            .fetch_one(&fixture.pool)
            .await?,
    )
}

#[tokio::test]
async fn waiting_run_exposes_scoped_input_metadata_and_a_stable_receipt() -> TestResult {
    let fixture = Fixture::new().await?;
    let run = gateway_caller(&fixture, &[]).await?;
    let run_id = run.run_id.0;
    let approval = park_gateway_approval(&fixture, run).await?;
    let path = format!("/v1/runs/{run_id}/inputs/{approval}");
    let snapshot = call(
        &fixture.router,
        fixture.request("GET", &format!("/v1/runs/{run_id}")),
        None,
    )
    .await?;
    assert_eq!(snapshot.status, StatusCode::OK);
    assert_eq!(snapshot.json["status"], "waiting");
    assert_eq!(snapshot.json["waitReason"], "input");
    let metadata = &snapshot.json["pendingInputs"][0];
    assert_eq!(metadata["inputId"], approval.to_string());
    assert_eq!(metadata["source"], "gateway");
    assert!(metadata.get("request").is_none());
    let detail = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(detail.status, StatusCode::OK);
    assert_eq!(detail.headers["cache-control"], "no-store");
    assert_eq!(detail.json["request"]["tool"], "Cancel");
    assert!(detail.json.get("catalogApproval").is_none());
    assert!(detail.json.get("applicationOnly").is_none());
    assert_eq!(detail.json["state"], "open");
    let body = json!({"action":"decline"});
    let wrong_actor = Request::builder()
        .method("POST")
        .uri(&path)
        .header("authorization", format!("Bearer {}", fixture.key))
        .header("patina-tenant", TENANT)
        .header("patina-actor", "another-actor");
    assert_eq!(
        call(&fixture.router, wrong_actor, Some(body.clone()))
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    let malformed = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(json!({"action":"declined"})),
    )
    .await?;
    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
    let decided = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(decided.status, StatusCode::OK);
    assert_eq!(decided.headers["cache-control"], "no-store");
    assert_eq!(decided.json["inputId"], approval.to_string());
    assert_eq!(decided.json["resolution"], "decline");
    assert!(decided.json["resolvedAt"].as_str().is_some());
    let repeated = call(&fixture.router, fixture.request("POST", &path), Some(body)).await?;
    assert_eq!(repeated.status, StatusCode::OK);
    assert_eq!(repeated.json, decided.json);
    let changed = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(json!({"action":"approve"})),
    )
    .await?;
    assert_eq!(changed.status, StatusCode::CONFLICT);
    Ok(())
}

async fn pending_choices(f: &Fixture) -> TestResult<[String; 4]> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};

    query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
        .bind(&f.profile)
        .bind(json!({"askUser":true}))
        .execute(&f.pool)
        .await?;
    let session = f.new_session().await?;
    let submitted = f
        .submit(session.id("id"), "questions", "", prompt("ask"))
        .await?;
    let run = accounting::claim(f).await?;
    let choice = |multiple, allow_other| {
        json!({
            "kind":"choice", "question":"Which format?", "header":"Format",
            "options":[{"id":"pdf","label":"PDF","recommended":true,"description":"For printing"},
                       {"id":"md","label":"Markdown"}],
            "multiple":multiple,"allowOther":allow_other
        })
    };
    let questions = patina_tools::ask_user::parse(&json!({"questions":[
        choice(false,false), choice(false,true), choice(true,true), choice(true,false)
    ]}))
    .ok_or("invalid questions")?;
    let wait = patina_tools::InputWait::Questions(questions);
    assert_eq!(
        park_call(
            &f.pool,
            run.fence,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    let path = format!("/v1/runs/{}", submitted.id("runId"));
    let snapshot = call(&f.router, f.request("GET", &path), None).await?;
    let inputs: [patina_contracts::v1::PendingInput; 4] =
        serde_json::from_value(snapshot.json["pendingInputs"].clone())?;
    Ok(inputs.map(|input| format!("{path}/inputs/{}", input.input_id)))
}

#[tokio::test]
async fn choice_answers_enforce_selection_and_preserve_the_recorded_source() -> TestResult {
    let f = Fixture::new().await?;
    let other = Fixture::new().await?;
    let urls = pending_choices(&f).await?;
    let post = |i: usize, value: Value| {
        call(
            &f.router,
            f.request("POST", &urls[i]),
            Some(json!({"action":"answer","value":value})),
        )
    };
    let get = |i: usize| call(&f.router, f.request("GET", &urls[i]), None);
    let open = get(1).await?;
    let question = &open.json["request"]["question"];
    assert_eq!(question["allowOther"], true);
    assert_eq!(question["options"][0]["recommended"], true);
    assert!(open.json.get("answerSource").is_none());
    let custom = json!({"source":"custom","text":"pdf"});
    let mixed = json!({"source":"mixed","optionIds":["md"],"text":"ü".repeat(8192)});
    for (i, value) in [
        (0, custom.clone()),
        (0, json!(["md"])),
        (0, json!({"source":"option","optionIds":["pdf","md"]})),
        (1, json!("HTML")),
        (1, mixed.clone()),
        (1, json!({"source":"custom","text":" "})),
        (1, json!({"source":"custom","text":"x\0y"})),
        (1, json!({"source":"custom","text":"ü".repeat(8193)})),
        (
            1,
            json!({"source":"custom","text":"HTML","optionIds":["md"]}),
        ),
        (2, json!("md")),
        (2, json!({"source":"option","optionIds":[]})),
        (2, json!({"source":"option","optionIds":["pdf","pdf"]})),
        (
            2,
            json!({"source":"mixed","optionIds":["unknown"],"text":"HTML"}),
        ),
        (2, json!({"source":"mixed","optionIds":[],"text":"HTML"})),
        (2, json!({"source":"mixed","optionIds":["md"],"text":""})),
        (3, mixed.clone()),
    ] {
        let invalid = post(i, value).await?;
        assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
        assert_eq!(invalid.json["code"], "invalid_request");
    }
    let hidden = call(
        &other.router,
        other.request("POST", &urls[1]),
        Some(json!({"action":"answer","value":custom})),
    )
    .await?;
    assert_eq!(hidden.status, StatusCode::NOT_FOUND);
    assert_eq!(hidden.json["code"], "not_found");
    for (i, value, source) in [
        (0, json!("md"), "option"),
        (1, custom, "custom"),
        (2, mixed, "mixed"),
        (
            3,
            json!({"source":"option","optionIds":["md","pdf"]}),
            "option",
        ),
    ] {
        let recorded = post(i, value.clone()).await?;
        assert_eq!(recorded.status, StatusCode::OK, "{}", recorded.json);
        let detail = get(i).await?;
        assert_eq!(detail.json["answerSource"], source);
        assert_eq!(
            detail.json["answer"],
            json!({"action":"answer","value":value})
        );
        assert_eq!(post(i, value).await?.json, recorded.json);
    }
    let conflict = post(1, json!({"source":"option","optionIds":["pdf"]})).await?;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(conflict.json["code"], "conflict");
    Ok(())
}

#[tokio::test]
async fn an_unknown_run_input_is_not_found_and_a_malformed_answer_is_refused() -> TestResult {
    let fixture = Fixture::new().await?;
    let path = format!("/v1/runs/{}/inputs/{}", Uuid::now_v7(), Uuid::now_v7());
    let read = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(read.status, StatusCode::NOT_FOUND);
    assert_eq!(read.headers["cache-control"], "no-store");
    let answered = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(json!({"action":"decline"})),
    )
    .await?;
    assert_eq!(answered.status, StatusCode::NOT_FOUND);
    for body in [
        json!({"action":"accept"}),
        json!({"action":"accept","content":null}),
    ] {
        let accepted = call(&fixture.router, fixture.request("POST", &path), Some(body)).await?;
        assert_eq!(accepted.status, StatusCode::NOT_FOUND, "{}", accepted.json);
    }
    let malformed = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(json!({"action":"maybe"})),
    )
    .await?;
    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
    assert_eq!(malformed.headers["cache-control"], "no-store");
    Ok(())
}

#[tokio::test]
async fn unsupported_adapters_are_refused_before_run_admission_writes() -> TestResult {
    for (adapter, kind) in [("other-adapter", "agent"), ("patina", "model")] {
        let fixture = Fixture::with_profile(adapter, kind, Some(1000)).await?;
        let session: Uuid = query_scalar(
            "INSERT INTO session (application_id, tenant_id, actor_id, profile_id, profile_revision)
             VALUES ($1, $2, $3, $4, 1) RETURNING id",
        )
        .bind(fixture.app)
        .bind(TENANT)
        .bind(ACTOR)
        .bind(&fixture.profile)
        .fetch_one(&fixture.pool)
        .await?;
        fixture
            .submit(
                &session.to_string(),
                "unsupported",
                "?includeReceipt=true",
                prompt("hi"),
            )
            .await?
            .assert_error(
                StatusCode::FORBIDDEN,
                "forbidden",
                "The profile is not available to this application.",
            );
        let (runs, receipts): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM run WHERE application_id = $1),
                    (SELECT count(*) FROM submission_receipt WHERE application_id = $1)",
        )
        .bind(fixture.app)
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!((runs, receipts), (0, 0));
    }
    Ok(())
}

#[tokio::test]
async fn run_lookup_reconcile_and_cancel_goldens() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let session = session.id("id");
    let reply = fixture
        .submit(session, "first", "?includeReceipt=true", prompt("hello"))
        .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
    let run_id = reply.id("runId");
    let run_path = format!("/v1/runs/{run_id}");
    let receipt = &reply.json["receipt"];
    let profile = &fixture.profile;
    let digest = json!({
        "version": "limit-aware-v1",
        "value": format!("{:x}", axum::body::Bytes::copy_from_slice(&Sha256::digest(format!(
            r#"{{"input":{{"kind":"text","text":"hello"}},"instructions":null,"profileId":"{profile}","profileRevision":1,"toolGateway":false}}"#
        )))),
    });
    let expected_receipt = json!({
        "sessionId": session, "runId": run_id, "idempotencyKey": "first",
        "profileId": profile, "profileRevision": 1, "digest": digest,
        "acceptedAt": wire_time(receipt, "acceptedAt"),
    });
    assert_eq!(
        stable_run(&reply.json),
        json!({
            "runId": run_id, "sessionId": session, "profileId": profile,
            "profileRevision": 1, "executionPolicyVersion":"root-ledger-v2", "status": "queued", "receipt": expected_receipt
        })
    );

    let reply = call(&fixture.router, fixture.request("GET", &run_path), None).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    let expected_run = json!({
        "executionPolicyVersion":"root-ledger-v2",
        "id": run_id, "sessionId": session, "profileId": profile, "profileRevision": 1, "status": "queued",
        "usage": { "inputTokens": null, "outputTokens": null }, "anomalies": [],
        "createdAt": wire_time(&reply.json, "createdAt"), "updatedAt": wire_time(&reply.json, "updatedAt"),
    });
    assert_eq!(stable_run(&reply.json), expected_run);

    let lookup = format!("/v1/sessions/{session}/runs/by-idempotency-key");
    let reply = call(
        &fixture.router,
        fixture
            .request("GET", &lookup)
            .header("idempotency-key", "first"),
        None,
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(stable_run(&reply.json), expected_run);

    let reconcile = format!("/v1/sessions/{session}/runs/reconcile");
    let reply = call(
        &fixture.router,
        fixture
            .request("POST", &reconcile)
            .header("idempotency-key", "first"),
        Some(json!({ "digest": digest })),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["cache-control"], "no-store");
    let mut snapshot = reply.json;
    snapshot["snapshot"]["run"] = stable_run(&snapshot["snapshot"]["run"]);
    assert_eq!(
        snapshot,
        json!({
            "type": "accepted", "receipt": expected_receipt,
            "snapshot": { "run": expected_run, "events": { "lastEventSeq": 1, "available": true } }
        })
    );
    for (key, expected) in [("first", "conflict"), ("other", "absent")] {
        let reply = call(
            &fixture.router,
            fixture
                .request("POST", &reconcile)
                .header("idempotency-key", key),
            Some(json!({ "digest": { "version": "limit-aware-v1", "value": "0".repeat(64) } })),
        )
        .await?;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.json, json!({ "type": expected }));
    }

    let reply = call(
        &fixture.router,
        fixture.request("POST", &format!("{run_path}/cancel")),
        None,
    )
    .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED);
    let mut expected = expected_run;
    expected["status"] = json!("cancelled");
    expected["updatedAt"] = json!(wire_time(&reply.json, "updatedAt"));
    expected["usage"] = json!({
        "inputTokens": null,
        "cachedInputTokens": null,
        "outputTokens": null,
        "reasoningTokens": null,
        "costUsd": null,
    });
    assert_eq!(stable_run(&reply.json), expected);
    Ok(())
}

#[tokio::test]
async fn cancel_wait_timeout_leaves_the_blocker_visible() -> TestResult {
    let f = Fixture::new().await?;
    let session = f.new_session().await?;
    let id = session.id("id");
    let submitted = f.submit(id, "first", "", prompt("hello")).await?;
    let run = accounting::claim(&f).await?;
    let path = format!("/v1/runs/{}/cancel?wait=1", submitted.id("runId"));
    let pending = call(&f.router, f.request("POST", &path), None).await?;
    assert_eq!(pending.status, StatusCode::ACCEPTED);
    assert_eq!(pending.json["status"], "running");
    f.submit(id, "next", "", prompt("continue"))
        .await?
        .assert_session_busy(submitted.id("runId"));
    patina_store::execution::finish_run(
        &f.pool,
        run.fence,
        patina_store::execution::Finished::Cancelled,
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn cancel_wait_checks_bounds_before_cancelling_and_releases_the_session() -> TestResult {
    use patina_store::execution::{Finished, finish_run, run_has_cancel_request};
    let f = Fixture::new().await?;
    let session = f.new_session().await?;
    let id = session.id("id");
    let submitted = f.submit(id, "first", "", prompt("hello")).await?;
    let path = format!("/v1/runs/{}/cancel", submitted.id("runId"));
    let run = accounting::claim(&f).await?;
    for query in ["wait=0", "wait=61", "wait=1&wait=2"] {
        let invalid = call(
            &f.router,
            f.request("POST", &format!("{path}?{query}")),
            None,
        )
        .await?;
        assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
    }
    assert!(!run_has_cancel_request(&f.pool, run.fence).await?);
    let worker = async {
        while !run_has_cancel_request(&f.pool, run.fence).await? {
            tokio::task::yield_now().await;
        }
        finish_run(&f.pool, run.fence, Finished::Cancelled).await?;
        Ok::<_, Box<dyn Error>>(())
    };
    let (reply, ()) = tokio::time::timeout(DB_TIMEOUT, async {
        tokio::try_join!(
            call(
                &f.router,
                f.request("POST", &format!("{path}?wait=10")),
                None
            ),
            worker
        )
    })
    .await??;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.json["status"], "cancelled");
    assert_eq!(
        f.submit(id, "next", "", prompt("continue")).await?.status,
        StatusCode::ACCEPTED
    );
    Ok(())
}

#[tokio::test]
async fn cross_application_and_actor_resources_are_hidden() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let session = session.id("id");
    let reply = fixture
        .submit(session, "first", "", prompt("hello"))
        .await?;
    let run = reply.id("runId");
    let (_, other_key) = application(&fixture.pool).await?;

    for (key, actor) in [(&other_key, ACTOR), (&fixture.key, "another-actor")] {
        let scoped = |method: &str, path: &str| {
            Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", format!("Bearer {key}"))
                .header("patina-tenant", TENANT)
                .header("patina-actor", actor)
        };
        let reply = call(
            &fixture.router,
            scoped("POST", &format!("/v1/sessions/{session}/runs"))
                .header("idempotency-key", "first"),
            Some(prompt("hello")),
        )
        .await?;
        reply.assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The session was not found.",
        );
        let reply = call(
            &fixture.router,
            scoped("GET", &format!("/v1/runs/{run}")),
            None,
        )
        .await?;
        reply.assert_error(StatusCode::NOT_FOUND, "not_found", "The run was not found.");
        let reply = call(
            &fixture.router,
            scoped("POST", &format!("/v1/sessions/{session}/runs/reconcile"))
                .header("idempotency-key", "first"),
            Some(json!({ "digest": { "version": "limit-aware-v1", "value": "0".repeat(64) } })),
        )
        .await?;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.json, json!({ "type": "unresolved" }));
    }
    Ok(())
}

#[tokio::test]
async fn session_deletion_is_scoped_and_has_durable_receipts() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let id = session.id("id");
    let path = format!("/v1/sessions/{id}");
    let receipt_path = format!("{path}/deletion-receipt");
    let router = &fixture.router;
    let (_, other_key) = application(&fixture.pool).await?;
    let assert_hidden = |reply: Reply| {
        reply.assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The deletion receipt was not found.",
        );
    };

    assert_hidden(call(router, fixture.request("GET", &receipt_path), None).await?);
    let unknown = format!("/v1/sessions/{}", Uuid::now_v7());
    let reply = call(router, fixture.request("DELETE", &unknown), None).await?;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    let submitted = fixture.submit(id, "first", "", prompt("hello")).await?;
    assert_eq!(submitted.status, StatusCode::ACCEPTED);
    let busy = call(router, fixture.request("DELETE", &path), None).await?;
    busy.assert_session_busy(submitted.id("runId"));
    assert_hidden(call(router, fixture.request("GET", &receipt_path), None).await?);

    let run_id = submitted.id("runId");
    let cancelled = call(
        router,
        fixture.request("POST", &format!("/v1/runs/{run_id}/cancel")),
        None,
    )
    .await?;
    assert_eq!(cancelled.status, StatusCode::ACCEPTED);

    let delete = || call(router, fixture.request("DELETE", &path), None);
    assert_eq!(delete().await?.status, StatusCode::NO_CONTENT);
    let session_id = id.parse::<Uuid>()?;
    let deletion_requested_at = || {
        query_scalar::<_, Option<String>>(
            "SELECT deletion_requested_at::text FROM session WHERE application_id = $1 AND id = $2",
        )
        .bind(fixture.app)
        .bind(session_id)
        .fetch_one(&fixture.pool)
    };
    let marked = deletion_requested_at().await?;
    assert!(marked.is_some());
    assert_eq!(delete().await?.status, StatusCode::NO_CONTENT);
    assert_eq!(deletion_requested_at().await?, marked);
    for key in ["first", "new"] {
        let reply = fixture.submit(id, key, "", prompt("hello")).await?;
        reply.assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The session was not found.",
        );
    }

    for (state, removed) in [("blocked", false), ("removed", true)] {
        if removed {
            while patina_store::retention::delete_pending_session_batch(
                &fixture.pool,
                Some(ApplicationId(fixture.app)),
                100,
                1_000,
            )
            .await?
            {}
        }

        let receipt = call(router, fixture.request("GET", &receipt_path), None).await?;
        assert_eq!(receipt.status, StatusCode::OK);
        assert_eq!(receipt.headers["cache-control"], "no-store");
        assert_eq!(
            receipt.json,
            json!({"type": "session", "sessionId": id, "state": state})
        );
        assert_eq!(delete().await?.status, StatusCode::NO_CONTENT);

        for (key, tenant, actor) in [
            (&other_key, TENANT, ACTOR),
            (&fixture.key, TENANT, "another-actor"),
            (&fixture.key, "another-tenant", ACTOR),
        ] {
            let scoped = |method: &str, path: &str| {
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header("authorization", format!("Bearer {key}"))
                    .header("patina-tenant", tenant)
                    .header("patina-actor", actor)
            };
            let reply = call(router, scoped("DELETE", &path), None).await?;
            assert_eq!(reply.status, StatusCode::NO_CONTENT);
            assert_hidden(call(router, scoped("GET", &receipt_path), None).await?);
        }
    }
    Ok(())
}

#[tokio::test]
async fn session_deletion_serializes_with_run_admission() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let id = session.id("id");
    let (deleted, submitted) = tokio::join!(
        call(
            &fixture.router,
            fixture.request("DELETE", &format!("/v1/sessions/{id}")),
            None,
        ),
        fixture.submit(id, "race", "", prompt("hello")),
    );
    assert!(matches!(
        (deleted?.status, submitted?.status),
        (StatusCode::NO_CONTENT, StatusCode::NOT_FOUND)
            | (StatusCode::CONFLICT, StatusCode::ACCEPTED)
    ));
    Ok(())
}

#[tokio::test]
async fn usd_ceiling_and_application_budget_at_admission() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let submit = |max| {
        fixture.submit(
            session.id("id"),
            "first",
            "",
            json!({"input":{"kind":"text","text":"hello"},"resourceLimits":{"maxUsd":max}}),
        )
    };
    for invalid in [json!(0), json!(-1), json!("NaN")] {
        let result = submit(invalid).await?;
        assert!(result.status.is_client_error(), "{}", result.json);
    }
    let accepted = submit(json!(0.25)).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(accepted.json["resources"]["spend"]["maxUsd"], 0.25);

    query("WITH updated AS (UPDATE application SET monthly_budget_usd=1 WHERE id=$1 RETURNING id)
                    INSERT INTO operator_reported_usage(application_id,idempotency_key,request_digest,service,quantity,unit,cost_usd,occurred_at)
                    SELECT id,'usage',sha256('usage'::bytea),'search',1,'call',1,now() FROM updated")
                    .bind(fixture.app)
                    .execute(&fixture.pool)
                    .await?;
    let new_session = fixture.new_session().await?;
    let mut refused = fixture
        .submit(new_session.id("id"), "second", "", prompt("hello"))
        .await?;
    let reset = refused
        .json
        .as_object_mut()
        .unwrap()
        .remove("resetsAt")
        .unwrap();
    chrono::DateTime::parse_from_rfc3339(reset.as_str().unwrap())?;
    refused.assert_error(
        StatusCode::TOO_MANY_REQUESTS,
        "application_budget_exhausted",
        "The application has reached its monthly USD budget.",
    );
    assert!(refused.headers["retry-after"].to_str()?.parse::<u64>()? > 0);
    assert_eq!(submit(json!(0.25)).await?.id("runId"), accepted.id("runId"));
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

#[tokio::test]
async fn box_wait_is_application_scoped_and_requires_no_input() -> TestResult {
    use patina_store::{
        execution::{WorkerRegistration, claim_run},
        mcp_tasks::{Destination, Parked, park_call},
    };
    let fixture = Fixture::new().await?;
    query("UPDATE profile_revision SET credential_ref=NULL,deadline_ms=60000 WHERE profile_id=$1")
        .bind(&fixture.profile)
        .execute(&fixture.pool)
        .await?;
    let session = fixture.new_session().await?;
    let accepted = fixture
        .submit(
            session.id("id"),
            "box-wait",
            "",
            json!({"input":{"kind":"text","text":"hello"}}),
        )
        .await?;
    let id = Uuid::parse_str(accepted.id("runId"))?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let run = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        60_000,
        60_000,
    )
    .await?
    .ok_or("missing run")?
    .fence;
    assert_eq!(run.run_id.0, id);
    let call_id = Uuid::now_v7();
    let event = json!({"toolCallId":call_id,"name":"read","input":"[masked]"});
    assert_eq!(
        park_call(&fixture.pool, run, call_id, "{}", Destination::Box(&event)).await?,
        Parked::Parked
    );
    let path = format!("/v1/runs/{id}");
    let reply = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.json["status"], "waiting");
    assert_eq!(reply.json["waitReason"], "box");
    assert_eq!(reply.json["pendingInputs"], json!([]));
    let foreign = Fixture::new().await?;
    let reply = call(&foreign.router, foreign.request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::NOT_FOUND);
    Ok(())
}

fn assert_error_schema(operation: &Value, status: StatusCode) {
    assert_eq!(
        operation["responses"][status.as_str()]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/ErrorResponse",
        "{} {status}",
        operation["operationId"]
    );
}

#[tokio::test]
async fn run_deadline_uses_the_shorter_present_limit_and_rejects_unbounded_overflow() -> TestResult
{
    let f = Fixture::new().await?;
    for (profile, requested, expected) in [
        (Some(1000), None, Some(1000)),
        (Some(1000), Some(2000), Some(1000)),
        (Some(1000), Some(500), Some(500)),
        (None, Some(500), Some(500)),
        (None, None, None),
        (None, Some(2_147_483_648_i64), None),
    ] {
        query("UPDATE profile_revision SET deadline_ms=$2 WHERE profile_id=$1")
            .bind(&f.profile)
            .bind(profile)
            .execute(&f.pool)
            .await?;
        let session = if requested == Some(2_147_483_648) {
            f.agent(json!({"limits":{"deadlineMs":500}})).await?
        } else {
            f.new_session().await?
        };
        let mut limits = json!({"maxTotalInputWaitMs":1234});
        if let Some(ms) = requested {
            limits["deadlineMs"] = json!(ms);
        }
        let accepted = f
            .submit(
                session.id("id"),
                "deadline",
                "",
                json!({
                    "input":{"kind":"text","text":"hello"}, "limits":limits
                }),
            )
            .await?;
        if requested == Some(2_147_483_648) {
            accepted.assert_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "The request is not valid: limits.deadlineMs.",
            );
        } else {
            assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
            let stored: (Option<i32>, i64) = sqlx::query_as(
                "SELECT deadline_ms, max_total_input_wait_ms FROM run
                 WHERE application_id=$1 AND id=$2",
            )
            .bind(f.app)
            .bind(Uuid::parse_str(accepted.id("runId"))?)
            .fetch_one(&f.pool)
            .await?;
            assert_eq!(stored, (expected, 1234));
        }
    }
    Ok(())
}

#[tokio::test]
async fn execution_tree_is_actor_scoped_and_variant_is_attribution_only() -> TestResult {
    let f = Fixture::new().await?;
    let session = f.new_session().await?;
    let mut body = prompt("private-submission-canary");
    body["experimentVariantId"] = json!("a-42");
    let first = f.submit(session.id("id"), "a", "", body.clone()).await?;
    assert_eq!(first.status, StatusCode::ACCEPTED, "{}", first.json);
    assert_eq!(first.json["executionPolicyVersion"], "root-ledger-v2");
    assert_eq!(first.json["experimentVariantId"], "a-42");
    let id = first.id("runId");
    body["experimentVariantId"] = json!("b");
    assert_eq!(
        f.submit(session.id("id"), "a", "", body.clone())
            .await?
            .status,
        StatusCode::CONFLICT
    );
    let unrelated = f.new_session().await?;
    assert_eq!(
        f.submit(unrelated.id("id"), "b", "", body).await?.status,
        StatusCode::ACCEPTED
    );
    let filtered = call(
        &f.router,
        f.request("GET", "/v1/executions?experimentVariantId=a-42"),
        None,
    )
    .await?;
    assert_eq!(filtered.json["rootIds"], json!([id]));
    let path = format!("/v1/executions/{id}");
    let result = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(result.status, StatusCode::OK, "{}", result.json);
    assert_eq!(result.headers["cache-control"], "no-store");
    assert_eq!(result.json["rootId"], id);
    assert_eq!(result.json["totals"], json!([]));
    assert_eq!(result.json["spans"].as_array().unwrap().len(), 1);
    assert_eq!(result.json["spans"][0]["id"], id);
    assert!(
        !result
            .json
            .to_string()
            .contains("private-submission-canary")
    );
    let (_, other) = application(&f.pool).await?;
    for (key, tenant, actor) in [
        (&f.key, TENANT, "different"),
        (&f.key, "another", ACTOR),
        (&other, TENANT, ACTOR),
    ] {
        let request = Request::get(&path)
            .header("authorization", format!("Bearer {key}"))
            .header("patina-tenant", tenant)
            .header("patina-actor", actor);
        assert_eq!(
            call(&f.router, request, None).await?.status,
            StatusCode::NOT_FOUND
        );
    }
    Ok(())
}
