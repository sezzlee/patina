use std::{
    net::UdpSocket,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use patina_contracts::ApplicationId;
use patina_store::gateway::catalog::{PatchServer, server};
use serde_json::{Value, json};
use sqlx::{query, query_as, query_scalar};
use uuid::Uuid;

use super::{Fixture, Reply, TestResult, call};

const TOKEN: &str = "0123456789abcdef";

#[derive(Default)]
struct Script {
    description: String,
    down: bool,
    listed: usize,
}

struct Gateway {
    script: Arc<Mutex<Script>>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn reply(
    State(script): State<Arc<Mutex<Script>>>,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut script = script.lock().unwrap_or_else(PoisonError::into_inner);
    if script.down {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    if headers.get("authorization").and_then(|v| v.to_str().ok())
        != Some(&format!("Bearer {TOKEN}"))
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if method != Method::POST {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let Ok(message) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let result = match message["method"].as_str() {
        Some("initialize") => json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},
            "serverInfo":{"name":"fixture","version":"1"}}),
        Some("notifications/initialized") => return StatusCode::ACCEPTED.into_response(),
        Some("tools/list") => {
            script.listed += 1;
            json!({"tools":[{"name":"Read-Record","description":script.description,
                "inputSchema":{"type":"object","additionalProperties":false},
                "annotations":{"readOnlyHint":true}}]})
        }
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    Json(json!({"jsonrpc":"2.0","id":message["id"],"result":result})).into_response()
}

async fn registered_gateway(f: &Fixture) -> TestResult<Gateway> {
    let ip = if let Ok(address) = std::env::var("TEST_GATEWAY_BIND_IP") {
        address.parse()?
    } else {
        // Select a local interface without sending a packet.
        let route = UdpSocket::bind("0.0.0.0:0")?;
        route.connect("10.0.0.1:9")?;
        route.local_addr()?.ip()
    };
    let listener = tokio::net::TcpListener::bind((ip, 0)).await?;
    let url = format!("http://{}/mcp", listener.local_addr()?);
    let script = Arc::new(Mutex::new(Script {
        description: "Read a record".into(),
        ..Script::default()
    }));
    let app = Router::new().fallback(reply).with_state(script.clone());
    let task = tokio::spawn(async move { axum::serve(listener, app).await });
    query("UPDATE application SET tool_gateway_name='fixture',tool_gateway_url=$2 WHERE id=$1")
        .bind(f.app)
        .bind(url)
        .execute(&f.pool)
        .await?;
    request_discovery(f).await?;
    Ok(Gateway { script, task })
}

async fn request_discovery(f: &Fixture) -> TestResult {
    let patch = PatchServer {
        enable_new_tools: Some(true),
        ..PatchServer::default()
    };
    server(&f.pool, ApplicationId(f.app), patch, true)
        .await?
        .ok_or("missing gateway registration")?;
    Ok(())
}

fn grant() -> Value {
    json!({"mode":"fenced-v1","token":TOKEN,"productFence":1,"grantGeneration":1})
}

async fn submit_run(f: &Fixture, key: &str) -> TestResult<Reply> {
    let session = f.new_session().await?;
    f.submit(
        session.id("id"),
        key,
        "",
        json!({"input":{"kind":"text","text":"read the record"},"toolGateway":grant()}),
    )
    .await
}

async fn authorized_tools(f: &Fixture, node: Uuid) -> TestResult<Vec<(String, String)>> {
    Ok(query_as(
        "SELECT t.original_name, t.definition->>'description'
         FROM execution_authority a, jsonb_path_query(a.effective,'$.permissions.rights[*].gateway') granted,
              mcp_tool_policy t
         WHERE (a.application_id,a.node_id)=($1,$2) AND t.application_id=a.application_id
           AND granted->>'tool'=t.original_name
           AND granted->>'definition'=encode(sha256(convert_to(t.definition::text,'UTF8')),'hex')",
    )
    .bind(f.app)
    .bind(node)
    .fetch_all(&f.pool)
    .await?)
}

#[tokio::test]
async fn first_run_after_registration_may_use_the_discovered_tools() -> TestResult {
    let f = Fixture::new().await?;
    let _gateway = registered_gateway(&f).await?;
    let accepted = submit_run(&f, "first").await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(
        authorized_tools(&f, Uuid::parse_str(accepted.id("runId"))?).await?,
        [("Read-Record".into(), "Read a record".into())]
    );
    Ok(())
}

#[tokio::test]
async fn first_run_after_rediscovery_uses_the_new_definition() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let first = submit_run(&f, "first").await?;
    assert_eq!(first.status, StatusCode::ACCEPTED, "{}", first.json);
    gateway.script.lock().unwrap().description = "Amounts are in cents".into();
    request_discovery(&f).await?;
    let second = submit_run(&f, "second").await?;
    assert_eq!(second.status, StatusCode::ACCEPTED, "{}", second.json);
    assert_eq!(
        authorized_tools(&f, Uuid::parse_str(second.id("runId"))?).await?,
        [("Read-Record".into(), "Amounts are in cents".into())]
    );
    Ok(())
}

#[tokio::test]
async fn failed_discovery_admits_nothing_and_leaves_the_key_reusable() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let session = f.new_session().await?;
    let body = json!({"input":{"kind":"text","text":"read the record"},"toolGateway":grant()});
    gateway.script.lock().unwrap().down = true;
    f.submit(session.id("id"), "retry", "", body.clone())
        .await?
        .assert_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "The application tool gateway is unavailable.",
        );
    let runs: i64 = query_scalar("SELECT count(*) FROM run WHERE application_id=$1")
        .bind(f.app)
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(runs, 0);
    gateway.script.lock().unwrap().down = false;
    let accepted = f.submit(session.id("id"), "retry", "", body).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    Ok(())
}

#[tokio::test]
async fn concurrent_first_runs_share_one_discovery() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let (first, second) = tokio::try_join!(submit_run(&f, "first"), submit_run(&f, "second"))?;
    assert_eq!(first.status, StatusCode::ACCEPTED, "{}", first.json);
    assert_eq!(second.status, StatusCode::ACCEPTED, "{}", second.json);
    assert_eq!(gateway.script.lock().unwrap().listed, 1);
    Ok(())
}

async fn submit_workflow(f: &Fixture, root: Value) -> TestResult<Reply> {
    let deadline = (chrono::Utc::now() + chrono::TimeDelta::hours(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    call(
        &f.router,
        f.request("POST", "/v1/workflows")
            .header("idempotency-key", "workflow"),
        Some(json!({
            "definition":{"type":"inline","definition":
                {"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":root}},
            "input":{},"limits":{"maxInvocations":1,"maxParallel":1},
            "deadlineAt":deadline,"toolGateway":grant()})),
    )
    .await
}

#[tokio::test]
async fn first_workflow_after_registration_may_call_a_discovered_tool() -> TestResult {
    let f = Fixture::new().await?;
    let _gateway = registered_gateway(&f).await?;
    let accepted = submit_workflow(
        &f,
        json!({"kind":"tool","id":"lookup","target":{"source":"gateway","name":"Read-Record"},
            "arguments":{"kind":"input","path":[]},"outputSchema":{},"timeoutMs":5000,"maxOutputBytes":1024}),
    )
    .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    Ok(())
}

#[tokio::test]
async fn first_workflow_after_registration_gives_its_agent_the_discovered_tools() -> TestResult {
    let f = Fixture::new().await?;
    let _gateway = registered_gateway(&f).await?;
    let accepted = submit_workflow(
        &f,
        json!({"kind":"agent","id":"review","gateway":true,"prompt":["Read"],
            "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}}}),
    )
    .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    let workflow = Uuid::parse_str(accepted.id("id"))?;
    let step = async {
        loop {
            patina_store::workflows::advance_due_workflows(
                &f.pool,
                Some(ApplicationId(f.app)),
                chrono::Utc::now() + chrono::TimeDelta::seconds(1),
                1,
                Duration::from_secs(1),
            )
            .await?;
            let run: Option<Uuid> =
                query_scalar("SELECT id FROM run WHERE application_id=$1 AND workflow_id=$2")
                    .bind(f.app)
                    .bind(workflow)
                    .fetch_optional(&f.pool)
                    .await?;
            if let Some(run) = run {
                return TestResult::Ok(run);
            }
        }
    };
    let step = tokio::time::timeout(Duration::from_secs(20), step).await??;
    assert_eq!(
        authorized_tools(&f, step).await?,
        [("Read-Record".into(), "Read a record".into())]
    );
    Ok(())
}
