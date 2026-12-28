mod accounting;
mod admin;
mod catalog;
mod events;
mod gateway_discovery;
mod gateway_grants;
mod isolation;
mod mcp_connections;
mod messages;
mod plans;
mod profiles;
mod routing;
mod run_admission;
mod run_inputs;
mod run_lifecycle;
mod session_deletion;
mod session_files;
mod session_policy;
mod skills;
mod submission;
mod workflows;

use std::{env, error::Error};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode},
};
use patina_api::router;
use patina_contracts::ApplicationId;
use patina_store::connect;
use serde_json::{Value, json};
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
        let pool = connect(patina_store::test_database::url().await?)
            .await
            .map_err(|_| "test database connection failed")?;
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

fn assert_error_schema(operation: &Value, status: StatusCode) {
    assert_eq!(
        operation["responses"][status.as_str()]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/ErrorResponse",
        "{} {status}",
        operation["operationId"]
    );
}
