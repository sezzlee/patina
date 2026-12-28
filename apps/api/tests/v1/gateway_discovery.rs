mod approvals;
mod grant_rotation;
mod registration;
mod user_catalog;
mod workflow_catalog;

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

use super::{ACTOR, Fixture, Reply, TENANT, TestResult, accounting, admin, call};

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
