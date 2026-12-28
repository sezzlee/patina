// file-length-exemption: Run and workflow admission tests use one scripted gateway to track discovery and grant rotation.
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
    actor: Option<String>,
    description: String,
    down: bool,
    refusal: Option<StatusCode>,
    listed: usize,
    catalog: Option<Value>,
}

pub(super) struct Gateway {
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
            if let Some(status) = script.refusal {
                return status.into_response();
            }
            script.listed += 1;
            if let Some(mut page) = script.catalog.clone() {
                let meta = &message["params"]["_meta"]["patina/gateway"];
                if meta["scope"]["actorId"] != script.actor.as_deref().unwrap_or(super::ACTOR)
                    || meta["scope"]["tenantId"] != super::TENANT
                    || meta["scope"].get("digest").is_some()
                {
                    return StatusCode::FORBIDDEN.into_response();
                }
                if meta["confirmOnly"] == true {
                    page["tools"] = json!([]);
                    page["_meta"]["patina/gateway"]["confirmed"] = json!(true);
                }
                page
            } else {
                json!({"tools":[{"name":"Read-Record","description":script.description,
                "inputSchema":{"type":"object","additionalProperties":false},
                "annotations":{"readOnlyHint":true}}]})
            }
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
    let definition:Value=query_scalar("SELECT definition FROM mcp_tool_policy WHERE application_id=$1 AND original_name='Read-Record'")
        .bind(f.app).fetch_one(&f.pool).await?;
    assert_eq!(
        definition,
        json!({"description":"Read a record","inputSchema":{"type":"object","additionalProperties":false},
        "outputSchema":null,"readOnly":true})
    );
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

fn workflow_request(gateway: &Gateway, root: &Value) -> TestResult<Value> {
    let deadline = (chrono::Utc::now() + chrono::TimeDelta::hours(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    Ok(json!({
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":root}},
        "input":{},"limits":{"maxInvocations":3,"maxParallel":1},"deadlineAt":deadline,
        "gatewayScopeId":Uuid::now_v7(),"toolGateway":user_submission(gateway,OFFER)?["toolGateway"]
    }))
}

async fn submit_workflow(f: &Fixture, body: Value) -> TestResult<Reply> {
    call(
        &f.router,
        f.request("POST", "/v1/workflows")
            .header("idempotency-key", "workflow"),
        Some(body),
    )
    .await
}

#[tokio::test]
async fn workflow_catalog_checks_unvisited_leaves_and_replays_without_listing() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let tool = json!({"kind":"tool","id":"lookup","target":{"source":"gateway","sourceId":"s","name":"records.get","effect":"read","inputSchema":{"type":"object"}},
        "arguments":{"kind":"input","path":[]},"outputSchema":{},"timeoutMs":5000,"maxOutputBytes":1024});
    let mut body = workflow_request(
        &gateway,
        &json!({"kind":"if","id":"choose","condition":{"kind":"literal","value":true},
        "whenTrue":{"kind":"value","id":"skip","value":{"kind":"literal","value":true}},"whenFalse":tool}),
    )?;
    let mut caught = body.clone();
    let mut handler = tool.clone();
    handler["id"] = json!("fallback");
    handler["target"]["sourceId"] = json!("other");
    caught["definition"]["definition"]["root"]["whenFalse"]["catch"] =
        json!([{"codes":["invocation_failed"],"then":handler}]);
    assert_eq!(
        submit_workflow(&f, caught).await?.json["code"],
        "authority_exceeded"
    );
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"read":[{"prefix":"records."}],"write":[{"exact":"records.set"}]}))
        .execute(&f.pool)
        .await?;
    for (field, value, code) in [
        ("name", json!("records.set"), "unsupported_capability"),
        ("sourceId", json!("other"), "authority_exceeded"),
        ("name", json!("records.absent"), "authority_exceeded"),
        (
            "inputSchema",
            json!({"type":"object","required":["id"]}),
            "unsupported_capability",
        ),
    ] {
        let mut invalid = body.clone();
        invalid["definition"]["definition"]["root"]["whenFalse"]["target"][field] = value;
        let reply = submit_workflow(&f, invalid).await?;
        assert_eq!(reply.json["code"], code, "{}", reply.json);
    }
    assert_eq!(query_scalar::<_,i64>("SELECT (SELECT count(*) FROM workflow WHERE application_id=$1)+(SELECT count(*) FROM execution_root WHERE application_id=$1)+(SELECT count(*) FROM workflow_event WHERE application_id=$1)+(SELECT count(*) FROM workflow_user_gateway_catalog WHERE application_id=$1)").bind(f.app).fetch_one(&f.pool).await?,0);
    let first = submit_workflow(&f, body.clone()).await?;
    assert_eq!(first.status, StatusCode::ACCEPTED, "{}", first.json);
    gateway.script.lock().unwrap().down = true;
    body["toolGateway"]["token"] = json!("replacement-token");
    assert_eq!(submit_workflow(&f, body.clone()).await?.json, first.json);
    body["gatewayScopeId"] = json!(Uuid::now_v7());
    assert_eq!(
        submit_workflow(&f, body).await?.status,
        StatusCode::CONFLICT
    );
    Ok(())
}

#[tokio::test]
async fn workflow_catalog_separates_connections_for_the_same_target_and_scope_id() -> TestResult {
    use patina_store::{
        sessions::ActorScope,
        workflows::{SubmitWorkflowOutcome as Outcome, submit_listed},
    };
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let cache = patina_tools::mcp::user_catalog::CatalogCache::default();
    let mut body = workflow_request(
        &gateway,
        &json!({"kind":"tool","id":"lookup",
        "target":{"source":"gateway","sourceId":"s","name":"records.get","effect":"read","inputSchema":{"type":"object"}},
        "arguments":{"kind":"literal","value":{}},"outputSchema":{},"timeoutMs":5000,"maxOutputBytes":1024}),
    )?;
    let mut rights = Vec::new();
    for (actor, connection) in [(super::ACTOR, "one"), ("actor.2", "two")] {
        let (digest, page) = connection_offer(&["records.get"], connection)?;
        body["toolGateway"]["catalogDigest"] = json!(digest);
        {
            let mut script = gateway.script.lock().unwrap();
            script.actor = Some(actor.into());
            script.catalog = Some(page);
        }
        let request: patina_contracts::v1::SubmitWorkflowRequest =
            serde_json::from_value(body.clone())?;
        let subject = ActorScope {
            application_id: ApplicationId(f.app),
            tenant_id: super::TENANT,
            actor_id: actor,
        };
        let admit = |listed| {
            submit_listed(
                &f.pool,
                subject,
                "same-key",
                &request,
                chrono::Utc::now(),
                listed,
            )
        };
        let Outcome::CatalogRequired(pending) = admit(None).await? else {
            return Err("listing required".into());
        };
        let listed = pending
            .list(&cache, request.tool_gateway.as_ref().ok_or("grant")?)
            .await?;
        let Outcome::Accepted(workflow) = admit(Some(&listed)).await? else {
            return Err("admission failed".into());
        };
        let (name,right):(String,String)=query_as("SELECT c.catalog::jsonb#>>'{tools,0,connectionId}',
            jsonb_path_query_first(a.effective,'$.permissions.rights[*].user_gateway.definition')#>>'{}'
            FROM workflow_gateway_catalog_pin c JOIN execution_authority a ON (a.application_id,a.root_id,a.node_id)=(c.application_id,c.root_id,c.workflow_id)
            WHERE (c.application_id,c.workflow_id,c.actor_id)=($1,$2,$3)").bind(f.app).bind(workflow.id.0).bind(actor).fetch_one(&f.pool).await?;
        assert_eq!(name, connection);
        assert_eq!(right, digest);
        rights.push(right);
    }
    assert_ne!(rights[0], rights[1]);
    Ok(())
}

#[tokio::test]
async fn workflow_catalog_rechecks_subject_scope_policy_and_registration_after_listing()
-> TestResult {
    use patina_store::{
        sessions::ActorScope,
        workflows::{SubmitWorkflowOutcome as Outcome, submit_listed},
    };
    use patina_tools::mcp::user_catalog::{CatalogCache, Refusal};
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let body = workflow_request(
        &gateway,
        &json!({"kind":"agent","id":"review","gateway":true,"prompt":["Read"],
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}}}),
    )?;
    let request: patina_contracts::v1::SubmitWorkflowRequest =
        serde_json::from_value(body.clone())?;
    let subject = ActorScope {
        application_id: ApplicationId(f.app),
        tenant_id: super::TENANT,
        actor_id: super::ACTOR,
    };
    let submit = |scope, req, listed| {
        submit_listed(&f.pool, scope, "scope", req, chrono::Utc::now(), listed)
    };
    let cache = CatalogCache::default();
    let Outcome::CatalogRequired(pending) = submit(subject, &request, None).await? else {
        return Err("no listing".into());
    };
    let listed = pending
        .list(&cache, request.tool_gateway.as_ref().ok_or("grant")?)
        .await?;
    for scope in [
        ActorScope {
            actor_id: "other",
            ..subject
        },
        ActorScope {
            tenant_id: "other",
            ..subject
        },
    ] {
        assert!(matches!(
            submit(scope, &request, Some(&listed)).await?,
            Outcome::CatalogRefused(Refusal::Mismatch)
        ));
    }
    let mut changed = body;
    changed["gatewayScopeId"] = json!(Uuid::now_v7());
    let changed = serde_json::from_value(changed)?;
    assert!(matches!(
        submit(subject, &changed, Some(&listed)).await?,
        Outcome::CatalogRefused(Refusal::Mismatch)
    ));
    query("UPDATE mcp_server_policy SET user_catalog_rules='{}' WHERE application_id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    assert!(matches!(
        submit(subject, &request, Some(&listed)).await?,
        Outcome::CatalogRefused(Refusal::Mismatch)
    ));
    rotate_catalog(&f).await?;
    assert!(matches!(
        submit(subject, &request, Some(&listed)).await?,
        Outcome::CatalogRefused(Refusal::Mismatch)
    ));
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM execution_root WHERE application_id=$1")
            .bind(f.app)
            .fetch_one(&f.pool)
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn team_lead_can_rotate_its_gateway_grant_but_an_assigned_member_cannot() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    query("UPDATE profile_revision SET settings=settings||'{\"callModels\":[\"fixture\"]}', deadline_ms=60000 WHERE profile_id=$1")
        .bind(&f.profile).execute(&f.pool).await?;
    let member = |name: &str| {
        json!({"name":name,"agent":{"type":"inline","definition":{"formatVersion":1,
        "profile":{"id":f.profile,"revision":1}}},"send":true,"wake":true,"assign":name=="lead"})
    };
    let team = call(
        &f.router,
        f.request("POST", "/v1/teams"),
        Some(json!({
            "members":[member("lead"),member("editor")],
            "limits":{"maxMessages":4,"maxParallel":2,"maxTasks":3,"maxTurns":8,"durationMs":60000}
        })),
    )
    .await?;
    let session = team.json["members"][0]["sessionId"]
        .as_str()
        .ok_or("lead session")?;
    let root = f
        .submit(session, "start", "", user_submission(&gateway, OFFER)?)
        .await?;
    assert_eq!(root.status, StatusCode::ACCEPTED, "{}", root.json);
    let lead = super::accounting::claim(&f).await?;
    let path = format!("/v1/runs/{}/gateway-grant", lead.fence.run_id.0);
    let current = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(current.status, StatusCode::OK);
    let mut expected = current.json;
    expected.as_object_mut().ok_or("grant")?.remove("runId");
    let rotation = json!({"expected":expected,"productFence":2,"token":"replacement-team-token"});
    let rotated = call(&f.router, f.request("POST", &path), Some(rotation.clone())).await?;
    assert_eq!(rotated.status, StatusCode::OK, "{}", rotated.json);
    assert_eq!(rotated.json["grantGeneration"], 2);
    let sent = patina_store::teams::command(
        &f.pool,
        lead.fence,
        "assign",
        &json!({"action":"assign","member":"editor","text":"review"}),
    )
    .await?;
    assert!(matches!(sent, patina_store::teams::Reply::Data(_)));
    let child = super::accounting::claim(&f).await?;
    let path = format!("/v1/runs/{}/gateway-grant", child.fence.run_id.0);
    assert_eq!(
        call(&f.router, f.request("POST", &path), Some(rotation))
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test]
async fn workflow_gateway_requires_tools_even_for_an_already_published_agent_step() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    query("UPDATE application SET catalog_management=true WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    let mut body = workflow_request(
        &gateway,
        &json!({"kind":"agent","id":"review","gateway":true,"prompt":["Read"],
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}}}),
    )?;
    let definition = json!({"kind":"workflow","definition":body["definition"]["definition"]});
    let publish = |key: &'static str| {
        call(
            &f.router,
            f.request("POST", "/v1/catalog")
                .header("idempotency-key", key),
            Some(json!({"name":key,"displayName":"Review","body":definition})),
        )
    };
    let published = publish("original").await?;
    assert_eq!(published.status, StatusCode::OK, "{}", published.json);
    query("UPDATE profile_revision SET capabilities=capabilities||'{\"tools\":false}' WHERE profile_id=$1")
        .bind(&f.profile).execute(&f.pool).await?;
    let validation = call(
        &f.router,
        f.request("POST", "/v1/catalog/validate"),
        Some(json!({"body":definition})),
    )
    .await?;
    assert_eq!(validation.status, StatusCode::OK);
    assert_eq!(
        validation.json["issues"][0]["code"], "unsupported_capability",
        "{}",
        validation.json
    );
    let new = publish("another").await?;
    let inline = submit_workflow(&f, body.clone()).await?;
    body["definition"] = json!({"type":"catalog","id":published.id("entryId"),"version":1});
    for refused in [new, inline, submit_workflow(&f, body).await?] {
        assert_eq!(
            refused.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            refused.json
        );
        assert_eq!(refused.json["code"], "unsupported_capability");
    }
    assert_eq!(gateway.script.lock().unwrap().listed, 0);
    Ok(())
}

#[tokio::test]
async fn workflow_catalog_pins_the_agent_subset_and_missing_names() -> TestResult {
    use patina_store::execution::{FinishState, Finished, finish_run};
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let mut body = workflow_request(
        &gateway,
        &json!({"kind":"agent","id":"review","gateway":true,"prompt":["Read"],
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},"tools":{"gateway":["records.get","records.absent","other.get"]}}}}),
    )?;
    body["limits"]["maxAttempts"] = json!(2);
    let mut review = body["definition"]["definition"]["root"].take();
    review["retry"] =
        json!({"maxAttempts":2,"initialDelayMs":30000,"backoffRate":1,"maxDelayMs":30000});
    let mut pending = review.clone();
    pending["id"] = json!("later");
    pending["agent"]["definition"]["tools"]["gateway"] = json!(["records.other"]);
    body["definition"]["definition"]["root"] =
        json!({"kind":"parallel","id":"both","branches":[review,pending]});
    let accepted = submit_workflow(&f, body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    query("UPDATE mcp_server_policy SET user_catalog_rules='{}' WHERE application_id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    let workflow = Uuid::parse_str(accepted.id("id"))?;
    let advance = |seconds| {
        patina_store::workflows::advance_due_workflows(
            &f.pool,
            Some(ApplicationId(f.app)),
            chrono::Utc::now() + chrono::TimeDelta::seconds(seconds),
            1,
            Duration::from_secs(1),
        )
    };
    let path = format!("/v1/workflows/{workflow}/invocations");
    let invocations = || call(&f.router, f.request("GET", &path), None);
    assert_eq!(advance(1).await?, 1);
    let claim = super::accounting::claim(&f).await?;
    let step = claim.fence.run_id.0;
    let (scope,missing,count):(Uuid,Value,i64)=query_as(
        "SELECT c.gateway_scope_id,r.unavailable_tools,(SELECT count(*) FROM run_user_gateway_catalog WHERE application_id=$1)
        FROM run r JOIN run_gateway_catalog_pin c ON (c.application_id,c.run_id)=(r.application_id,r.id)
        WHERE (r.application_id,r.id)=($1,$2)").bind(f.app).bind(step).fetch_one(&f.pool).await?;
    let page = invocations().await?;
    assert_eq!(page.json["invocations"][0]["runId"], json!(step));
    assert_eq!(page.json["invocations"][0]["unavailableTools"], missing);
    let pending = &page.json["invocations"][1];
    assert_eq!(pending["attempts"], 0);
    assert_eq!(
        pending["unavailableTools"],
        json!([{"name":"records.other","reason":"not_offered"}])
    );
    assert_eq!(
        finish_run(&f.pool, claim.fence, Finished::Cancelled).await?,
        FinishState::Finished
    );
    assert_eq!(advance(3).await?, 1);
    let page = invocations().await?;
    let retry = &page.json["invocations"][0];
    assert_eq!(retry["attempts"], 1);
    assert!(retry["runId"].is_null());
    assert_eq!(retry["unavailableTools"], missing);
    let detail = super::admin::run_detail(&f, &step.to_string()).await?;
    assert_eq!(
        detail["unavailableTools"],
        json!({"notPermitted":1,"notOffered":1})
    );
    assert!(!detail.to_string().contains("records."));
    assert_eq!(json!(scope), body["gatewayScopeId"]);
    assert_eq!(count, 0);
    assert_eq!(
        missing,
        json!([{"name":"other.get","reason":"not_permitted"},{"name":"records.absent","reason":"not_offered"}])
    );
    Ok(())
}

async fn rotate_catalog(f: &Fixture) -> TestResult {
    let mut tx = f.pool.begin().await?;
    let generation: i64 = query_scalar(
        "UPDATE application SET gateway_registration_generation=gateway_registration_generation+1
        WHERE id=$1 RETURNING gateway_registration_generation",
    )
    .bind(f.app)
    .fetch_one(&mut *tx)
    .await?;
    query("UPDATE mcp_server_policy SET registration_generation=$2,user_catalog_rules='{}' WHERE application_id=$1")
        .bind(f.app).bind(generation).execute(&mut *tx).await?;
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"read":[{"prefix":"records."}]}))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn user_catalog_refuses_invalid_submissions_and_workflows_before_listing() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let session = f.new_session().await?;
    let mut body = json!({"input":{"kind":"text","text":"read"},"toolGateway":grant()});
    body["toolGateway"]["catalogDigest"] = json!("a".repeat(64));
    let disabled = |reply: Reply| {
        reply.assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "gateway_catalog_disabled",
            "Per-user gateway catalogs are disabled.",
        );
    };
    disabled(f.submit(session.id("id"), "key", "", body.clone()).await?);
    rotate_catalog(&f).await?;
    for invalid in [json!("A".repeat(64)), json!("a"), json!(null), json!(4)] {
        body["toolGateway"]["catalogDigest"] = invalid;
        f.submit(session.id("id"), "key", "", body.clone())
            .await?
            .assert_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "gateway_catalog_digest_invalid",
                "toolGateway.catalogDigest must be 64 lowercase hexadecimal digits.",
            );
    }
    body["toolGateway"] = grant();
    f.submit(session.id("id"), "key", "", body)
        .await?
        .assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "gateway_catalog_digest_missing",
            "This gateway requires toolGateway.catalogDigest.",
        );
    let mut request = workflow_request(
        &gateway,
        &json!({"kind":"value","id":"ok","value":{"kind":"literal","value":1}}),
    )?;
    request["toolGateway"] = grant();
    assert_eq!(
        submit_workflow(&f, request).await?.status,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert!(
        patina_store::gateway::catalog::pending_discovery(&f.pool, ApplicationId(f.app))
            .await?
            .is_none()
    );
    assert_eq!(gateway.script.lock().unwrap().listed, 0);
    Ok(())
}

const OFFER: &[&str] = &["records.get", "records.set", "other.get"];

fn offer(names: &[&str]) -> TestResult<(String, Value)> {
    connection_offer(names, "c")
}

fn connection_offer(names: &[&str], connection: &str) -> TestResult<(String, Value)> {
    use patina_contracts::v1::{GatewayCatalogTool, gateway_catalog_digest};
    let mut tools = Vec::<GatewayCatalogTool>::new();
    let mut wire = Vec::new();
    for &name in names {
        let mut identity =
            json!({"sourceId":"s","connectionId":connection,"authorizationRevision":"1"});
        if name != "records.set" {
            identity["effect"] = json!("read");
        }
        let mut item =
            json!({"name":name,"description":"private fixture","inputSchema":{"type":"object"}});
        for (key, value) in identity.as_object().ok_or("expected identity fields")? {
            item[key] = value.clone();
        }
        tools.push(serde_json::from_value(item)?);
        wire.push(
            json!({"name":name,"description":"private fixture","inputSchema":{"type":"object"},
            "_meta":{"patina/gateway":identity},"annotations":{"readOnlyHint":true}}),
        );
    }
    let digest = gateway_catalog_digest(&tools)?;
    let page = json!({"_meta":{"patina/gateway":{"catalogDigest":digest}},"tools":wire});
    Ok((digest, page))
}

fn user_submission(gateway: &Gateway, names: &[&str]) -> TestResult<Value> {
    let (digest, page) = offer(names)?;
    gateway
        .script
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .catalog = Some(page);
    let mut body = json!({"input":{"kind":"text","text":"read"},"toolGateway":grant()});
    body["toolGateway"]["catalogDigest"] = json!(digest);
    Ok(body)
}

async fn gateway_session(f: &Fixture, policy: Value) -> TestResult<Reply> {
    call(&f.router, f.request("POST", "/v1/sessions"), Some(json!({
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
        "policy":{"version":1,"tools":{"gateway":policy}}
    }))).await
}

async fn snapshot(f: &Fixture, run: &str) -> TestResult<Reply> {
    call(
        &f.router,
        f.request("GET", &format!("/v1/runs/{run}")),
        None,
    )
    .await
}

#[tokio::test]
async fn user_catalog_reports_only_intersected_names_and_replays_the_admitted_decision()
-> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"read":[{"prefix":"records."}],"write":[{"exact":"records.set"}]}))
        .execute(&f.pool)
        .await?;
    let agent_tools = [
        "records.get",
        "records.set",
        "absent",
        "other.get",
        "agent.only",
    ];
    let session_tools = [
        "other.get",
        "records.set",
        "absent",
        "session.only",
        "absent",
    ];
    let session = call(&f.router, f.request("POST", "/v1/sessions"), Some(json!({
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},
            "tools":{"gateway":agent_tools}}},
        "policy":{"version":1,"approvals":"decline","tools":{"gateway":{"mode":"allowlist",
            "tools":session_tools}}}
    }))).await?;
    let session = session.id("id");
    let body = user_submission(&gateway, OFFER)?;
    let missing = json!([
        {"name":"absent","reason":"not_offered"},
        {"name":"other.get","reason":"not_permitted"},
        {"name":"records.set","reason":"not_permitted"}
    ]);
    let accepted = f.submit(session, "report", "", body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(accepted.json["unavailableTools"], missing);
    let run = accepted.id("runId");
    let detail = super::admin::run_detail(&f, run).await?;
    let contains_requested_name = |body: &Value| {
        let text = body.to_string();
        agent_tools
            .iter()
            .chain(&session_tools)
            .any(|name| text.contains(*name))
    };
    assert!(contains_requested_name(&accepted.json));
    assert!(!contains_requested_name(&detail));
    assert_eq!(
        detail["unavailableTools"],
        json!({"notOffered":1,"notPermitted":2})
    );
    let rights: Value = query_scalar(
        "SELECT jsonb_path_query_array(effective,'$.permissions.rights[*].user_gateway')
         FROM execution_authority WHERE application_id=$1 AND node_id=$2",
    )
    .bind(f.app)
    .bind(Uuid::parse_str(run)?)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(rights, json!([]));
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"read":[{"exact":"other.get"}]}))
        .execute(&f.pool)
        .await?;
    gateway.script.lock().unwrap().down = true;
    let replay = f.submit(session, "report", "", body).await?;
    assert_eq!(replay.id("runId"), run);
    assert_eq!(replay.json["unavailableTools"], missing);
    assert_eq!(snapshot(&f, run).await?.json["unavailableTools"], missing);
    assert_eq!(gateway.script.lock().unwrap().listed, 1);
    let other = Fixture::new().await?;
    snapshot(&other, run).await?.assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The run was not found.",
    );
    Ok(())
}

#[tokio::test]
async fn user_catalog_strict_refusal_leaves_no_run_pin_or_charge_and_key_can_be_reused()
-> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let session = f
        .agent(json!({"tools":{"gateway":["other.get","records.get","records.extra"]}}))
        .await?;
    let session = session.id("id");
    let mut body = user_submission(&gateway, OFFER)?;
    body["requireGatewayTools"] = json!(true);
    let refused = f.submit(session, "strict", "", body).await?;
    assert_eq!(
        refused.status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        refused.json
    );
    assert_eq!(
        refused.json,
        json!({
            "code":"gateway_tools_unavailable",
            "message":"One or more requested gateway tools are unavailable.",
            "requestId": refused.headers["x-request-id"].to_str()?,
            "details":{"unavailableTools":[
                {"name":"other.get","reason":"not_permitted"},
                {"name":"records.extra","reason":"not_offered"}
            ]}
        })
    );
    let counts: (i64, i64, i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM run WHERE application_id=$1),
                (SELECT count(*) FROM run_user_gateway_catalog WHERE application_id=$1),
                (SELECT count(*) FROM execution_root WHERE application_id=$1),
                (SELECT count(*) FROM execution_charge WHERE application_id=$1)",
    )
    .bind(f.app)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(counts, (0, 0, 0, 0));
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"read":[{"prefix":"records."},{"exact":"other.get"}]}))
        .execute(&f.pool)
        .await?;
    let mut body = user_submission(&gateway, &["records.get", "other.get", "records.extra"])?;
    body["requireGatewayTools"] = json!(true);
    let accepted = f.submit(session, "strict", "", body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert!(accepted.json.get("unavailableTools").is_none());
    let run = snapshot(&f, accepted.id("runId")).await?;
    assert_eq!(run.status, StatusCode::OK);
    assert!(run.json.get("unavailableTools").is_none());
    let detail = super::admin::run_detail(&f, accepted.id("runId")).await?;
    assert!(detail.get("unavailableTools").is_none());
    body["requireGatewayTools"] = json!(false);
    let conflict = f.submit(session, "strict", "", body).await?;
    assert_eq!(conflict.json["code"], "idempotency_conflict");
    Ok(())
}

#[tokio::test]
async fn user_catalog_profile_and_ceiling_limit_grants_without_requesting_names() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
        .bind(&f.profile).bind(json!({"toolPolicy":{"gateway":{"mode":"allowlist","tools":["records.get","profile.only"]}}}))
        .execute(&f.pool).await?;
    query("UPDATE mcp_server_policy SET tool_ceiling=$2,user_catalog_rules=$3 WHERE application_id=$1")
        .bind(f.app).bind(json!({"mode":"allowlist","tools":["other.get","ceiling.only"]}))
        .bind(json!({"read":[{"prefix":"records."},{"prefix":"other."}]})).execute(&f.pool).await?;
    let mut body = user_submission(&gateway, OFFER)?;
    body["requireGatewayTools"] = json!(true);
    for (key, session) in [
        ("omitted", f.new_session().await?),
        ("all", gateway_session(&f, json!({"mode":"all"})).await?),
    ] {
        let response = f.submit(session.id("id"), key, "", body.clone()).await?;
        assert_eq!(response.status, StatusCode::ACCEPTED, "{}", response.json);
        assert!(response.json.get("unavailableTools").is_none());
    }
    let session = gateway_session(
        &f,
        json!({"mode":"allowlist","tools":["records.get","other.get"]}),
    )
    .await?;
    let response = f.submit(session.id("id"), "named", "", body).await?;
    assert_eq!(
        response.json["details"],
        json!({"unavailableTools":[
            {"name":"other.get","reason":"not_permitted"},
            {"name":"records.get","reason":"not_permitted"}
        ]})
    );
    Ok(())
}

#[tokio::test]
async fn user_catalog_reports_all_missing_names_from_a_129_name_session_allowlist() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let mut names: Vec<_> = (0..128).map(|n| format!("records.{n:03}")).collect();
    let missing: Vec<_> = names
        .iter()
        .map(|name| json!({"name":name,"reason":"not_offered"}))
        .collect();
    names.push("records.get".into());
    let session = gateway_session(&f, json!({"mode":"allowlist","tools":names})).await?;
    let body = user_submission(&gateway, &["records.get"])?;
    let accepted = f.submit(session.id("id"), "long", "", body).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(accepted.json["unavailableTools"], json!(missing));
    let run = snapshot(&f, accepted.id("runId")).await?;
    assert_eq!(run.json["unavailableTools"], json!(missing));
    Ok(())
}

#[tokio::test]
async fn static_gateway_rejects_strict_admission_and_stores_no_report() -> TestResult {
    let f = Fixture::new().await?;
    let _gateway = registered_gateway(&f).await?;
    let session = f
        .agent(json!({"tools":{"gateway":["Read-Record","absent"]}}))
        .await?;
    let body = json!({"input":{"kind":"text","text":"read"},"toolGateway":grant()});
    let mut strict = body.clone();
    strict["requireGatewayTools"] = json!(true);
    f.submit(session.id("id"), "static", "", strict)
        .await?
        .assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The request is not valid: requireGatewayTools.",
        );
    let accepted = f.submit(session.id("id"), "static", "", body).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert!(accepted.json.get("unavailableTools").is_none());
    let id = accepted.id("runId");
    let run = snapshot(&f, id).await?;
    assert_eq!(run.status, StatusCode::OK);
    assert!(run.json.get("unavailableTools").is_none());
    let stored: Option<Value> =
        query_scalar("SELECT unavailable_tools FROM run WHERE application_id=$1 AND id=$2")
            .bind(f.app)
            .bind(Uuid::parse_str(id)?)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(stored, None);
    assert_eq!(
        authorized_tools(&f, Uuid::parse_str(id)?).await?,
        [("Read-Record".into(), "Read a record".into())]
    );
    Ok(())
}

#[tokio::test]
async fn user_catalog_rechecks_registration_pins_exact_rights_and_replays_without_discovery()
-> TestResult {
    use patina_contracts::{ProfileId, SessionId, v1::SubmitRunRequest};
    use patina_store::runs::{
        AcceptRunOutcome, RequestedTools, RunAdmission, accept_run_with_tools,
    };
    use patina_tools::mcp::user_catalog::{CatalogCache, Refusal};
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let session = f.new_session().await?;
    let (digest, page) = offer(OFFER)?;
    let mut body = json!({"input":{"kind":"text","text":"read"},"toolGateway":grant()});
    body["toolGateway"]["catalogDigest"] = json!(digest);
    let request: SubmitRunRequest = serde_json::from_value(body.clone())?;
    let receipt = request.digest(&ProfileId(f.profile.clone()), 1)?;
    let grant = request.tool_gateway.as_ref().ok_or("missing grant")?;
    let admission = RunAdmission {
        application_id: ApplicationId(f.app),
        session_id: SessionId(Uuid::parse_str(session.id("id"))?),
        idempotency_key: "key",
        request_digest: &receipt,
        include_receipt: true,
        input: &body["input"],
        instructions: None,
        output_schema: None,
        deadline_ms: None,
        max_output_tokens: 128,
        model: None,
        weight: 1,
        unsupported_limit: None,
        options: patina_store::runs::RunOptions::default(),
    };
    let accept = |listed| {
        accept_run_with_tools(
            &f.pool,
            &admission,
            RequestedTools {
                gateway: Some(grant),
                listed,
                ..Default::default()
            },
        )
    };
    let cache = CatalogCache::default();
    let list = || async {
        let AcceptRunOutcome::CatalogRequired(pending) = accept(None).await.unwrap() else {
            panic!("expected catalog discovery")
        };
        pending.list(&cache, grant).await
    };
    let mut changed = page.clone();
    changed["tools"][0]["description"] = json!("changed");
    gateway.script.lock().unwrap().catalog = Some(changed);
    assert!(matches!(list().await, Err(Refusal::Mismatch)));
    gateway.script.lock().unwrap().catalog = Some(page.clone());
    let before_policy = list().await?;
    query("UPDATE mcp_server_policy SET user_catalog_rules='{}' WHERE application_id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    assert!(matches!(
        accept(Some(&before_policy)).await?,
        AcceptRunOutcome::CatalogRefused(Refusal::Mismatch)
    ));
    let _ = list().await?;
    rotate_catalog(&f).await?;
    let stale = list().await?;
    rotate_catalog(&f).await?;
    assert!(matches!(
        accept(Some(&stale)).await?,
        AcceptRunOutcome::CatalogRefused(Refusal::Mismatch)
    ));
    let count: i64 = query_scalar("SELECT count(*) FROM run WHERE application_id=$1")
        .bind(f.app)
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(count, 0);
    let _ = list().await?;
    let mut replaced = page.clone();
    replaced["_meta"]["patina/gateway"]["catalogDigest"] = json!("0".repeat(64));
    gateway.script.lock().unwrap().catalog = Some(replaced);
    assert!(matches!(list().await, Err(Refusal::Mismatch)));
    gateway.script.lock().unwrap().catalog = Some(page);
    let listed = list().await?;
    let AcceptRunOutcome::Accepted(accepted) = accept(Some(&listed)).await? else {
        return Err("catalog admission failed".into());
    };
    let run = accepted.run.id;
    check_user_pin(&f, run).await?;
    gateway.script.lock().unwrap().down = true;
    let replay = f.submit(session.id("id"), "key", "", body.clone()).await?;
    assert_eq!(replay.id("runId"), run.0.to_string());
    body["toolGateway"]["catalogDigest"] = json!("f".repeat(64));
    assert_eq!(
        f.submit(session.id("id"), "key", "", body).await?.status,
        StatusCode::CONFLICT
    );
    Ok(())
}

async fn check_user_pin(f: &Fixture, run: patina_contracts::RunId) -> TestResult {
    use patina_store::{gateway::user_catalog::pinned, sessions::ActorScope};
    let scope = ActorScope {
        application_id: ApplicationId(f.app),
        tenant_id: super::TENANT,
        actor_id: super::ACTOR,
    };
    let encoded = pinned(&f.pool, scope, run).await?.ok_or("missing pin")?;
    assert!(encoded.contains("private fixture"));
    for foreign in [
        ActorScope {
            tenant_id: "other",
            ..scope
        },
        ActorScope {
            actor_id: "other",
            ..scope
        },
        ActorScope {
            application_id: ApplicationId(Uuid::now_v7()),
            ..scope
        },
    ] {
        assert!(pinned(&f.pool, foreign, run).await?.is_none());
    }
    let rights: Vec<(String, bool)> = query_as(
        "SELECT g->>'definition',(g->>'write')::boolean FROM execution_authority a
        JOIN run_user_gateway_catalog c ON (c.application_id,c.run_id)=(a.application_id,a.node_id),
        jsonb_path_query(a.effective,'$.permissions.rights[*].user_gateway') g
        WHERE a.application_id=$1 AND a.node_id=$2 AND c.tenant_id=$3 AND c.actor_id=$4",
    )
    .bind(f.app)
    .bind(run.0)
    .bind(super::TENANT)
    .bind(super::ACTOR)
    .fetch_all(&f.pool)
    .await?;
    let tool = serde_json::from_value(
        json!({"name":"records.get","description":"private fixture",
        "inputSchema":{"type":"object"},"sourceId":"s","connectionId":"c","authorizationRevision":"1","effect":"read"}),
    )?;
    assert_eq!(
        rights,
        [(
            patina_contracts::v1::gateway_catalog_digest(&[tool])?,
            false
        )]
    );
    let authority: String = query_scalar(
        "SELECT effective::text FROM execution_authority WHERE application_id=$1 AND node_id=$2",
    )
    .bind(f.app)
    .bind(run.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(!authority.contains("records.get"));
    let worker = patina_store::execution::WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 120_000).await?;
    let rejected = query("UPDATE worker_registration SET adapters=adapters #- '{patina,maintenanceUserCatalogVersion}' WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&f.pool).await.err().ok_or("incompatible worker registered")?;
    assert_eq!(
        rejected.as_database_error().and_then(|e| e.constraint()),
        Some("require_user_catalog_worker")
    );

    Ok(())
}

async fn parked_catalog_write(
    f: &Fixture,
    gateway: &Gateway,
    expire: bool,
) -> TestResult<(Uuid, Uuid)> {
    let run = write_caller(f, gateway, &[]).await?;
    park_write(f, run, expire).await
}

pub(super) async fn workflow_caller(
    f: &Fixture,
    flow: &Value,
) -> TestResult<(Gateway, patina_store::execution::RunFence)> {
    let gateway = registered_gateway(f).await?;
    let run = write_caller(f, &gateway, std::slice::from_ref(flow)).await?;
    Ok((gateway, run))
}

async fn write_caller(
    f: &Fixture,
    gateway: &Gateway,
    workflows: &[Value],
) -> TestResult<patina_store::execution::RunFence> {
    rotate_catalog(f).await?;
    query("UPDATE application SET allow_approval_forwarding=true WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"write":[{"prefix":"records."}]}))
        .execute(&f.pool)
        .await?;
    query(
        "UPDATE profile_revision SET deadline_ms=60000,settings=settings||$2 WHERE profile_id=$1",
    )
    .bind(&f.profile)
    .bind(json!({"toolPolicy":{"native":"none","gateway":{"mode":"all"}}}))
    .execute(&f.pool)
    .await?;
    let session=call(&f.router,f.request("POST","/v1/sessions"),Some(json!({
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},"tools":{"workflows":workflows}}},
        "policy":{"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"forward","gatewayApprovalKind":"gateway_tool"}
    }))).await?;
    if !workflows.is_empty() {
        query("UPDATE profile_revision p SET settings=settings||jsonb_build_object(
        'callModels',jsonb_build_array(p.settings->'model'),
        'callTargets',jsonb_path_query_array(x.manifest,'$.targets[*].digest') || jsonb_path_query_array(x.manifest,'$.targets[*].targets.*.agent.digest'))
        FROM session s JOIN execution_snapshot x ON (s.application_id,s.snapshot_id)=(x.application_id,x.id)
        WHERE (s.application_id,s.id)=($1,$2) AND p.profile_id=s.profile_id AND p.revision=s.profile_revision")
        .bind(f.app).bind(Uuid::parse_str(session.id("id"))?).execute(&f.pool).await?;
    }
    let digest = "934d3dd6a90b771e54ea6a54873c86744b8539a46bec650c61a07ae63b06ff95";
    gateway
        .script
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .catalog = Some(json!({
        "_meta":{"patina/gateway":{"catalogDigest":digest}},"tools":[{
            "name":"records.set-private-731","description":"write-sentinel",
            "inputSchema":{"type":"object","additionalProperties":false,"title":"schema-sentinel-731","properties":{"note":{"type":"string"}}},
            "_meta":{"patina/gateway":{"sourceId":"records","connectionId":"one","authorizationRevision":"v1","effect":"write"}}
        }]
    }));
    let mut auth = grant();
    auth["catalogDigest"] = json!(digest);
    let accepted = f
        .submit(
            session.id("id"),
            "approval",
            "",
            json!({"input":{"kind":"text","text":"write"},"toolGateway":auth}),
        )
        .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED);
    Ok(super::accounting::claim(f).await?.fence)
}

pub(super) async fn park_write(
    f: &Fixture,
    run: patina_store::execution::RunFence,
    expire: bool,
) -> TestResult<(Uuid, Uuid)> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    use sha2::{Digest, Sha256};
    let id = run.run_id.0;
    let (generation,digest):(i64,String)=query_as("SELECT registration_generation,digest FROM run_gateway_catalog_pin WHERE (application_id,run_id)=($1,$2)").bind(f.app).bind(id).fetch_one(&f.pool).await?;
    let identity = json!([
        f.app,
        generation,
        super::TENANT,
        super::ACTOR,
        "records",
        "one",
        "v1",
        "records.set-private-731",
        "write",
        digest
    ]);
    let name = query_scalar("SELECT encode(sha256(convert_to($1,'UTF8')),'hex')")
        .bind(identity.to_string())
        .fetch_one(&f.pool)
        .await?;
    let arguments = json!({"note":"argument-sentinel-731"});
    if expire {
        query("UPDATE run SET input_wait_ms=1 WHERE application_id=$1 AND id=$2")
            .bind(f.app)
            .bind(id)
            .execute(&f.pool)
            .await?;
    }
    let wait = patina_tools::InputWait::Write {
        server: None,
        name,
        arguments: Sha256::digest(arguments.to_string()).into(),
        catalog_arguments: Some(arguments),
        summary: "Arguments hidden".into(),
    };
    assert_eq!(
        park_call(
            &f.pool,
            run,
            Uuid::now_v7(),
            "{}",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    let input: Uuid =
        query_scalar("SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2")
            .bind(f.app)
            .bind(id)
            .fetch_one(&f.pool)
            .await?;
    Ok((id, input))
}

#[tokio::test]
async fn user_catalog_approval_is_disclosed_only_on_the_application_input_route() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let (id, input) = parked_catalog_write(&f, &gateway, false).await?;
    let arguments = json!({"note":"argument-sentinel-731"});
    let path = format!("/v1/runs/{id}/inputs/{input}");
    for status in [StatusCode::TOO_MANY_REQUESTS, StatusCode::BAD_GATEWAY] {
        gateway.script.lock().unwrap().refusal = Some(status);
        for (method, body) in [("GET", None), ("POST", Some(json!({"action":"approve"})))] {
            let retry = call(&f.router, f.request(method, &path), body).await?;
            retry.assert_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "Gateway access could not be confirmed. Retry the input request.",
            );
        }
    }
    gateway.script.lock().unwrap().refusal = None;
    let detail = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(detail.headers["cache-control"], "no-store");
    assert_eq!(
        detail.json["catalogApproval"]["tool"],
        "records.set-private-731"
    );
    assert_eq!(detail.json["catalogApproval"]["arguments"], arguments);
    let key = Uuid::now_v7().to_string();
    let router =
        patina_api::router_with_admin(f.pool.clone(), Duration::from_millis(500), Some(&key));
    let panel = |method: &str, url: &str| {
        axum::http::Request::builder()
            .uri(url)
            .method(method)
            .header("authorization", format!("Bearer {key}"))
    };
    let settings = format!("/admin/v1/applications/{}/gateway/catalog", f.app);
    let revision = call(&router, panel("GET", &settings), None).await?.json["revision"].clone();
    let blocked = call(
        &router,
        panel("PUT", &settings),
        Some(json!({
            "expectedRevision":revision, "policy":{"mode":"static"}
        })),
    )
    .await?;
    blocked.assert_error(
        StatusCode::CONFLICT,
        "gateway_catalog_drain_required",
        "Drain open gateway executions before switching catalog modes.",
    );
    for url in [
        format!("/admin{path}"),
        format!("/admin/v1/runs/{id}/events/page"),
        format!("/admin/v1/applications/{}/gateway/catalog", f.app),
    ] {
        let reply = call(&router, panel("GET", &url), None).await?;
        assert_eq!(reply.status, StatusCode::OK);
        let text = reply.json.to_string();
        assert!(!text.contains("set-private-731") && !text.contains("-sentinel"));
    }
    let denied = call(
        &router,
        panel("POST", &format!("/admin{path}")),
        Some(json!({"action":"approve"})),
    )
    .await?;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    let receipt = call(
        &f.router,
        f.request("POST", &path),
        Some(json!({"action":"approve"})),
    )
    .await?;
    assert_eq!(receipt.status, StatusCode::OK);
    assert!(!receipt.json.to_string().contains("-sentinel"));
    Ok(())
}

#[tokio::test]
async fn gateway_catalog_switch_guards_legacy_discovery_and_registration_updates() -> TestResult {
    let f = Fixture::new().await?;
    let _gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let rejected = query("INSERT INTO mcp_tool_policy(application_id,original_name,definition) VALUES($1,'records.get','{}')")
        .bind(f.app).execute(&f.pool).await.unwrap_err();
    assert_eq!(
        rejected.as_database_error().and_then(|e| e.constraint()),
        Some("require_static_gateway_policy")
    );
    let generation: i64 = query_scalar(
        "UPDATE application SET gateway_registration_generation=gateway_registration_generation+1
         WHERE id=$1 RETURNING gateway_registration_generation",
    )
    .bind(f.app)
    .fetch_one(&f.pool)
    .await?;
    let rules: Value = query_scalar(
        "UPDATE mcp_server_policy SET registration_generation=$2
         WHERE application_id=$1 RETURNING user_catalog_rules",
    )
    .bind(f.app)
    .bind(generation)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(rules, json!({}));
    Ok(())
}

#[tokio::test]
async fn user_catalog_late_approval_expires_before_revocation() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let (id, input) = parked_catalog_write(&f, &gateway, true).await?;
    query(
        "SELECT pg_sleep(greatest(0, extract(epoch FROM expires_at-clock_timestamp())))
         FROM run_input WHERE application_id=$1 AND run_id=$2 AND id=$3",
    )
    .bind(f.app)
    .bind(id)
    .bind(input)
    .execute(&f.pool)
    .await?;
    let path = format!("/v1/runs/{id}/inputs/{input}");
    let reply = call(
        &f.router,
        f.request("POST", &path),
        Some(json!({"action":"approve"})),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    let detail = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(detail.json["state"], "expired");
    Ok(())
}

#[tokio::test]
async fn standalone_workflow_grant_rotation_is_scoped_and_preserves_the_pin() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let body = workflow_request(
        &gateway,
        &json!({"kind":"agent","id":"review","gateway":true,"prompt":["Read"],
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}}}),
    )?;
    let accepted = submit_workflow(&f, body.clone()).await?;
    let id = accepted.id("id");
    let unrelated = call(
        &f.router,
        f.request("POST", "/v1/workflows")
            .header("idempotency-key", "independent"),
        Some(body.clone()),
    )
    .await?;
    let unrelated_path = format!("/v1/workflows/{}/gateway-grant", unrelated.id("id"));
    let path = format!("/v1/workflows/{id}/gateway-grant");
    let version = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(version.headers["cache-control"], "no-store");
    let registration: i64 =
        query_scalar("SELECT gateway_registration_generation FROM application WHERE id=$1")
            .bind(f.app)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(
        version.json,
        json!({"registration":registration,"productFence":1,"grantGeneration":1})
    );
    let rotation =
        json!({"expected":version.json,"productFence":2,"token":"renewed-workflow-token"});
    check_workflow_grant_scope(&f, &path, &rotation).await?;
    let mut stale = rotation.clone();
    stale["expected"]["registration"] = json!(registration + 1);
    let mut reused = rotation.clone();
    reused["token"] = json!(TOKEN);
    for invalid in [stale, reused] {
        assert_eq!(
            call(&f.router, f.request("POST", &path), Some(invalid))
                .await?
                .status,
            StatusCode::CONFLICT
        );
    }
    let rotate = || call(&f.router, f.request("POST", &path), Some(rotation.clone()));
    let (a, b) = tokio::try_join!(rotate(), rotate())?;
    let (success, conflict) = if a.status == StatusCode::OK {
        (a, b)
    } else {
        (b, a)
    };
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(success.headers["cache-control"], "no-store");
    assert_eq!(
        success.json,
        json!({"registration":registration,"productFence":2,"grantGeneration":2})
    );
    assert_eq!(
        call(&f.router, f.request("GET", &unrelated_path), None)
            .await?
            .json,
        version.json
    );
    let lower = json!({"expected":success.json,"productFence":1,"token":"yet-another-token"});
    assert_eq!(
        call(&f.router, f.request("POST", &path), Some(lower))
            .await?
            .status,
        StatusCode::CONFLICT
    );
    let pin:(Uuid,String)=query_as("SELECT gateway_scope_id,digest FROM workflow_gateway_catalog_pin WHERE (application_id,workflow_id)=($1,$2)")
        .bind(f.app).bind(Uuid::parse_str(id)?).fetch_one(&f.pool).await?;
    assert_eq!(json!(pin.0), body["gatewayScopeId"]);
    assert_eq!(pin.1, body["toolGateway"]["catalogDigest"]);
    rotate_catalog(&f).await?;
    assert_eq!(
        call(&f.router, f.request("GET", &path), None).await?.status,
        StatusCode::NOT_FOUND
    );
    let stale = json!({"expected":success.json,"productFence":3,"token":"third-workflow-token"});
    assert_ne!(
        call(&f.router, f.request("POST", &path), Some(stale))
            .await?
            .status,
        StatusCode::OK
    );
    Ok(())
}

async fn check_workflow_grant_scope(f: &Fixture, path: &str, rotation: &Value) -> TestResult {
    for (tenant, actor) in [(super::TENANT, "other"), ("other", super::ACTOR)] {
        for method in ["GET", "POST"] {
            let request = axum::http::Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", format!("Bearer {}", f.key))
                .header("patina-tenant", tenant)
                .header("patina-actor", actor);
            assert_eq!(
                call(
                    &f.router,
                    request,
                    (method == "POST").then(|| rotation.clone())
                )
                .await?
                .status,
                StatusCode::NOT_FOUND
            );
        }
    }
    let other = Fixture::new().await?;
    assert_eq!(
        call(&other.router, other.request("GET", path), None)
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    Ok(())
}
