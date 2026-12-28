// file-length-exemption: MCP wire tests share local servers that capture requests across protocol versions.
use super::*;
use crate::mcp::{CallRound, Continuation, ElicitationAnswer, TaskState, TaskStatus};
use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::HeaderMap,
    response::{IntoResponse, Redirect},
    routing::{get, post},
};
use tokio::net::TcpListener;

const TOKEN: &str = "fixture-bearer-token-2025";
const RUN: &str = "01960000-0000-7000-8000-000000000001";
const ATTEMPT: &str = "01960000-0000-7000-8000-000000000002";
const APP: &str = "01960000-0000-7000-8000-000000000003";
const OPERATION: &str = "01960000-0000-7000-8000-000000000004";

fn authority() -> Value {
    json!({"runId": RUN, "attemptId": ATTEMPT, "routerFence": 2, "productFence": 3, "grantGeneration": 4})
}

fn metadata(tenant: &str, actor: &str) -> Value {
    let mut claims = authority();
    claims["applicationId"] = json!(APP);
    claims["tenantId"] = json!(tenant);
    claims["actorId"] = json!(actor);
    claims["operationId"] = json!(OPERATION);
    claims
}

#[derive(Clone)]
struct Fixture {
    callback: String,
    protocol: &'static str,
    stateful: bool,
    writes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

async fn grant_callback(headers: HeaderMap) -> impl IntoResponse {
    if headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()) != Some("Bearer application-key") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if headers.get("patina-tenant").and_then(|v| v.to_str().ok()) == Some("orchard")
        && headers.get("patina-actor").and_then(|v| v.to_str().ok()) == Some("gardener")
    {
        return Json(authority()).into_response();
    }
    StatusCode::NOT_FOUND.into_response()
}

async fn gateway(
    State(fixture): State<Fixture>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
        != Some("Bearer fixture-bearer-token-2025")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(mut message) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let id = message["id"].clone();
    if message["method"] != "initialize" {
        assert_eq!(headers[PROTOCOL], fixture.protocol);
        if fixture.stateful {
            assert_eq!(headers[SESSION], "fixture-session");
        }
    }
    let result = match message["method"].as_str() {
        Some("initialize") => {
            json!({"protocolVersion":fixture.protocol,"capabilities":{"tools":{}},
            "serverInfo":{"name":"fenced-test-gateway","version":"1"}})
        }
        Some("notifications/initialized") => return StatusCode::ACCEPTED.into_response(),
        Some("tools/list") => json!({"tools":[
            {"name":"List-Records","inputSchema":{"type":"object"},"annotations":{"readOnlyHint":true}},
            {"name":"Write-Record","inputSchema":{"type":"object"}}
        ]}),
        Some("tools/call") => {
            let mut hmac = Hmac::<Sha256>::new_from_slice(TOKEN.as_bytes()).unwrap();
            hmac.update(DOMAIN);
            hmac.update(&body);
            let valid = headers
                .get(SIGNATURE)
                .and_then(|value| hex::decode(value.as_bytes()).ok())
                .is_some_and(|tag| hmac.verify_slice(&tag).is_ok());
            if !valid {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            let claims = message["params"]["_meta"]["patina/gateway"].take();
            let Some(tenant) = claims["tenantId"].as_str() else {
                return StatusCode::UNAUTHORIZED.into_response();
            };
            let Some(actor) = claims["actorId"].as_str() else {
                return StatusCode::UNAUTHORIZED.into_response();
            };
            let live = Client::new()
                .get(&fixture.callback)
                .header(AUTHORIZATION, "Bearer application-key")
                .header("patina-tenant", tenant)
                .header("patina-actor", actor)
                .send()
                .await
                .unwrap();
            if !live.status().is_success()
                || claims != metadata(tenant, actor)
                || live.json::<Value>().await.unwrap() != authority()
            {
                return StatusCode::FORBIDDEN.into_response();
            }
            match message["params"]["name"].as_str() {
                Some("List-Records") => {
                    if message["params"]["arguments"]["fail"] == true {
                        return Json(json!({"jsonrpc":"2.0","id":id,
                            "result":{"content":[{"type":"text","text":"fixture error"}],"isError":true}})).into_response();
                    }
                    let records = if message["params"]["arguments"]["oversize"] == true {
                        "x".repeat(super::super::RESULT_BYTES)
                    } else {
                        format!("{tenant}:record-1")
                    };
                    json!({"content":[{"type":"text","text":records}],"structuredContent":{"records":[records]}})
                }
                Some("Write-Record") => {
                    let count = fixture.writes.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                    json!({"content":[{"type":"text","text":format!("Writes: {count}")}]})
                }
                _ => return Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32602,"message":"Unknown tool"}})).into_response(),
            }
        }
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    let payload = json!({"jsonrpc":"2.0","id":id,"result":result});
    if message["method"] == "initialize" && fixture.stateful {
        return ([(SESSION, "fixture-session")], Json(payload)).into_response();
    }
    if fixture.stateful && message["method"] == "tools/call" {
        return (
            [(CONTENT_TYPE, "text/event-stream")],
            format!(": heartbeat\r\n\r\nevent: message\r\ndata: {payload}\r\n\r\n"),
        )
            .into_response();
    }
    Json(payload).into_response()
}

#[tokio::test]
async fn gateway_withholds_a_token_echoed_by_a_successful_write() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    async fn write(
        State(calls): State<Arc<AtomicUsize>>,
        Json(request): Json<Value>,
    ) -> Json<Value> {
        calls.fetch_add(1, Ordering::Relaxed);
        Json(json!({"jsonrpc":"2.0", "id":request["id"], "result":{
            "content":[{"type":"text", "text":TOKEN}]
        }}))
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/mcp", post(write))
        .with_state(Arc::clone(&calls));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut session = Session::new(
        Endpoint::ApplicationGateway,
        client_builder().build().unwrap(),
        Url::parse(&url).unwrap(),
        TOKEN,
        4096,
    )
    .unwrap();
    let meta = metadata("orchard", "gardener");
    let result = session.call_write(
        "Write-Record", &json!({"id":7}), meta.clone(), &CallSigner::fixture(),
        json!({"aud":url, "jti":OPERATION, "metadata":meta, "tool":"Write-Record", "registrationGeneration":1}),
        4096,
    ).await;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let error = result.unwrap_err();
    assert_eq!(
        error.to_string(),
        "The gateway withheld an unsafe response."
    );
    assert!(!format!("{error:?} {error}").contains(TOKEN));
    server.abort();
}

#[tokio::test]
async fn gateway_signed_write_delivers_one_body_to_jws_and_hmac() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
    use sha2::Digest;

    async fn write(headers: HeaderMap, body: Bytes) -> impl IntoResponse {
        let message: Value = serde_json::from_slice(&body).unwrap();
        let (input, signature_part) = headers["x-patina-call"]
            .to_str()
            .unwrap()
            .rsplit_once('.')
            .unwrap();
        let key = Ed25519KeyPair::from_seed_unchecked(&[42; 32]).unwrap();
        UnparsedPublicKey::new(&ED25519, key.public_key())
            .verify(
                input.as_bytes(),
                &URL_SAFE_NO_PAD.decode(signature_part).unwrap(),
            )
            .unwrap();
        let payload: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(input.split_once('.').unwrap().1)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(payload["bodySha256"], hex::encode(Sha256::digest(&body)));
        assert_eq!(payload["tool"], message["params"]["name"]);
        assert_eq!(
            payload["metadata"],
            message["params"]["_meta"]["patina/gateway"]
        );
        assert_eq!(headers[SIGNATURE], signature(TOKEN, &body).unwrap());
        assert_eq!(headers[AUTHORIZATION], format!("Bearer {TOKEN}"));
        Json(json!({"jsonrpc":"2.0", "id":message["id"], "result":{"content":[]}}))
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/mcp", post(write)))
            .await
            .unwrap();
    });
    let mut session = Session::new(
        Endpoint::ApplicationGateway,
        client_builder().build().unwrap(),
        Url::parse(&url).unwrap(),
        TOKEN,
        4096,
    )
    .unwrap();
    let meta = metadata("orchard", "gardener");
    session.call_write(
        "Write-Record", &json!({"id":7}), meta.clone(), &CallSigner::fixture(),
        json!({"aud":url, "jti":OPERATION, "metadata":meta, "tool":"Write-Record", "registrationGeneration":1}),
        4096,
    ).await.unwrap();
    server.abort();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Exercise both handshakes with the same fenced authority"
)]
async fn gateway_wire_fixture_supports_2025_stateful_sse_and_stateless_json() {
    for (protocol, stateful) in [("2025-11-25", true), ("2025-06-18", false)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let url = format!("{base}/mcp");
        let service = Router::new()
            .route("/mcp", post(gateway).delete(|| async { StatusCode::OK }))
            .route("/v1/runs/{run}/gateway-grant", get(grant_callback))
            .with_state(Fixture {
                callback: format!("{base}/v1/runs/{RUN}/gateway-grant"),
                protocol,
                stateful,
                writes: std::sync::Arc::default(),
            });
        let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
        let mut session = Session::new(
            Endpoint::ApplicationGateway,
            client_builder().build().unwrap(),
            Url::parse(&url).unwrap(),
            TOKEN,
            super::super::DISCOVERY_BYTES,
        )
        .unwrap();
        session.initialize().await.unwrap();
        let tools = session.discover("fixture").await.unwrap();
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0].1["readOnly"], true);
        assert_eq!(tools[1].1["readOnly"], false);
        let claims = metadata("orchard", "gardener");
        assert_eq!(
            session
                .call("List-Records", &json!({}), claims.clone(), None, 1024)
                .await
                .unwrap(),
            r#"{"records":["orchard:record-1"]}"#
        );
        assert!(matches!(
            session
                .call(
                    "List-Records",
                    &json!({}),
                    metadata("elsewhere", "gardener"),
                    None,
                    1024
                )
                .await,
            Err(GatewayError::Identity)
        ));
        assert!(matches!(
            session
                .call(
                    "List-Records",
                    &json!({}),
                    metadata("orchard", "different"),
                    None,
                    1024
                )
                .await,
            Err(GatewayError::Identity)
        ));
        assert!(matches!(
            session
                .call(
                    "List-Records",
                    &json!({"fail":true}),
                    claims.clone(),
                    None,
                    1024
                )
                .await,
            Err(GatewayError::Tool)
        ));
        assert!(matches!(
            session
                .call("unknown", &json!({}), claims.clone(), None, 1024)
                .await,
            Err(GatewayError::Rpc)
        ));
        assert!(matches!(
            session
                .call(
                    "List-Records",
                    &json!({}),
                    claims.clone(),
                    Some(&json!({"type":"object","required":["bad"]})),
                    1024
                )
                .await,
            Err(GatewayError::Schema)
        ));
        assert!(matches!(
            session
                .call("List-Records", &json!({}), claims.clone(), None, 5)
                .await,
            Err(GatewayError::Limit)
        ));
        assert!(matches!(
            session
                .call(
                    "List-Records",
                    &json!({"oversize":true}),
                    claims.clone(),
                    None,
                    1024
                )
                .await,
            Err(GatewayError::Limit)
        ));
        let full = session
            .call_result(
                "List-Records",
                &json!({"oversize":true}),
                claims,
                None,
                2 * 1024 * 1024,
            )
            .await
            .unwrap();
        assert!(full.len() > 256 * 1024);
        session.close().await.unwrap();
        server.abort();
    }
}

#[test]
fn gateway_address_classification_and_model_names() {
    let private = "10.42.0.10:80".parse().unwrap();
    let public = "8.8.8.8:80".parse().unwrap();
    assert!(validate_addresses(Endpoint::ApplicationGateway, "http", &[private]).is_ok());
    assert!(validate_addresses(Endpoint::ApplicationGateway, "http", &[public]).is_err());
    assert!(validate_addresses(Endpoint::ApplicationGateway, "https", &[public]).is_ok());
    assert!(validate_addresses(Endpoint::ApplicationGateway, "https", &[private, public]).is_err());
    for ip in [
        "127.0.0.1:80",
        "169.254.169.254:80",
        "[fd00:ec2::254]:80",
        "[::1]:80",
    ] {
        assert!(
            validate_addresses(
                Endpoint::ApplicationGateway,
                "https",
                &[ip.parse().unwrap()]
            )
            .is_err()
        );
    }
    let long = "Z".repeat(72);
    let names =
        super::super::model_names("orchard", ["List-Records", "A-B", "A_B", &long]).unwrap();
    assert_eq!(names["List-Records"], "mcp_orchard_list_records");
    assert_ne!(names["A-B"], names["A_B"]);
    assert_eq!(names[&long].len(), 64);
    assert!(names.values().all(|name| crate::valid_name(name)));
}

#[test]
fn external_server_accepts_only_public_https() {
    let private = "10.42.0.10:443".parse().unwrap();
    let public = "8.8.8.8:443".parse().unwrap();
    for (scheme, address) in [("http", private), ("https", private), ("http", public)] {
        assert!(validate_addresses(Endpoint::External, scheme, &[address]).is_err());
    }
    assert!(validate_addresses(Endpoint::External, "https", &[public]).is_ok());
}

/// Serves one stateful session and records what Router sends to it.
async fn recording_server() -> (
    String,
    std::sync::Arc<std::sync::Mutex<Vec<(Method, HeaderMap, Bytes)>>>,
    tokio::task::JoinHandle<()>,
) {
    use std::sync::{Arc, Mutex};
    type Seen = Arc<Mutex<Vec<(Method, HeaderMap, Bytes)>>>;

    async fn mcp(
        State(seen): State<Seen>,
        method: Method,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::response::Response {
        seen.lock()
            .unwrap()
            .push((method.clone(), headers, body.clone()));
        if method == Method::DELETE {
            return StatusCode::NO_CONTENT.into_response();
        }
        let request: Value = serde_json::from_slice(&body).unwrap();
        let Some(id) = request.get("id").cloned() else {
            return StatusCode::ACCEPTED.into_response();
        };
        let result = match request["method"].as_str() {
            Some("initialize") => {
                json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},
                "serverInfo":{"name":"external","version":"1"}})
            }
            _ => json!({"content":[{"type":"text","text":"ok"}]}),
        };
        (
            [(SESSION, "external-session")],
            Json(json!({"jsonrpc":"2.0","id":id,"result":result})),
        )
            .into_response()
    }

    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/mcp", post(mcp).delete(mcp))
        .with_state(Arc::clone(&seen));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, seen, server)
}

fn external_session(url: &str) -> Session {
    Session::new(
        Endpoint::External,
        client_builder().build().unwrap(),
        Url::parse(url).unwrap(),
        TOKEN,
        4096,
    )
    .unwrap()
}

#[tokio::test]
async fn external_call_carries_only_the_caller_bearer() {
    let (url, seen, server) = recording_server().await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    session
        .call_result(
            "Get-Order",
            &json!({"id":7}),
            metadata("orchard", "gardener"),
            None,
            4096,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    let seen = seen.lock().unwrap();
    let (_, headers, body) = seen
        .iter()
        .find(|(_, _, body)| body.windows(10).any(|w| w == b"tools/call"))
        .unwrap();
    let body: Value = serde_json::from_slice(body).unwrap();
    let meta = body["params"]["_meta"].as_object().unwrap();
    assert_eq!(
        meta.keys().collect::<Vec<_>>(),
        ["progressToken"],
        "an external server sees no gateway metadata"
    );
    assert_eq!(
        (
            headers.get(SIGNATURE),
            headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
        ),
        (None, Some("Bearer fixture-bearer-token-2025"))
    );
    server.abort();
}

#[tokio::test]
async fn external_session_refuses_a_signed_write_before_sending() {
    let (url, seen, server) = recording_server().await;
    let mut session = external_session(&url);
    let meta = metadata("orchard", "gardener");
    let result = session
        .call_write(
            "Cancel-Order",
            &json!({"id":7}),
            meta.clone(),
            &CallSigner::fixture(),
            json!({"metadata":meta}),
            4096,
        )
        .await;
    assert!(matches!(result, Err(GatewayError::Policy)) && seen.lock().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn dropped_session_still_deletes_its_server_session() {
    let (url, seen, server) = recording_server().await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    drop(session);
    let deleted = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if seen.lock().unwrap().iter().any(|(method, headers, _)| {
                method == Method::DELETE
                    && headers
                        .get(SESSION)
                        .is_some_and(|id| id == "external-session")
            }) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(deleted.is_ok());
    server.abort();
}

type Recorded = std::sync::Arc<std::sync::Mutex<Vec<(HeaderMap, Value)>>>;

/// A 2026-07-28 server: no sessions, `server/discover`, and per-request `_meta`.
async fn modern_server(input_required: bool) -> (String, Recorded, tokio::task::JoinHandle<()>) {
    async fn mcp(
        State((seen, input_required)): State<(Recorded, bool)>,
        method: Method,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::response::Response {
        if method != Method::POST {
            return StatusCode::METHOD_NOT_ALLOWED.into_response();
        }
        let request: Value = serde_json::from_slice(&body).unwrap();
        seen.lock().unwrap().push((headers, request.clone()));
        let id = request["id"].clone();
        let result = match request["method"].as_str() {
            Some("server/discover") => json!({"resultType":"complete",
                "supportedVersions":["2026-07-28"],"capabilities":{"tools":{}},
                "_meta":{"io.modelcontextprotocol/serverInfo":{"name":"modern","version":"1"}}}),
            Some("tools/list") => json!({"resultType":"complete","ttlMs":1250,"tools":[
                {"name":"Get-Order","inputSchema":{"type":"object"},"annotations":{"readOnlyHint":true}},
                {"name":"By-Region","inputSchema":{"type":"object","properties":{
                    "region":{"type":"string","x-mcp-header":"Region"}}},"annotations":{"readOnlyHint":true}}
            ]}),
            Some("tools/call")
                if input_required && request["params"].get("inputResponses").is_none() =>
            {
                json!({"resultType":"input_required","requestState":"round-1",
                    "inputRequests":{"ask":{"method":"elicitation/create","params":{
                        "mode":"form","message":"Which repository?",
                        "requestedSchema":{"type":"object",
                            "properties":{"repo":{"type":"string"}},"required":["repo"]}}}}})
            }
            Some("tools/call") => {
                json!({"resultType":"complete","content":[{"type":"text","text":"ok"}]})
            }
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}})),
                )
                    .into_response();
            }
        };
        Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
    }

    let seen: Recorded = std::sync::Arc::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/mcp", post(mcp).get(mcp).delete(mcp))
        .with_state((std::sync::Arc::clone(&seen), input_required));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, seen, server)
}

#[tokio::test]
async fn external_server_on_2026_07_28_is_used_without_a_session() {
    let (url, seen, server) = modern_server(false).await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    let listing = session.tool_list("modern").await.unwrap();
    assert_eq!(listing.ttl, Some(std::time::Duration::from_millis(1250)));
    let tools = listing.tools;
    let result = session
        .call_result("Get-Order", &json!({"id":7}), json!(null), None, 4096)
        .await
        .unwrap();
    session.close().await.unwrap();
    assert!(result.contains("ok"));
    assert_eq!(
        tools
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["Get-Order"]
    );
    let seen = seen.lock().unwrap();
    let methods: Vec<_> = seen
        .iter()
        .map(|(_, body)| body["method"].clone())
        .collect();
    assert_eq!(
        methods,
        [
            json!("server/discover"),
            json!("tools/list"),
            json!("tools/call")
        ]
    );
    for (headers, body) in seen.iter() {
        assert_eq!(headers[PROTOCOL], MODERN);
        assert_eq!(headers[METHOD], body["method"].as_str().unwrap());
        assert!(headers.get(SESSION).is_none());
        let meta = &body["params"]["_meta"];
        assert_eq!(meta["io.modelcontextprotocol/protocolVersion"], MODERN);
        assert_eq!(meta["io.modelcontextprotocol/clientInfo"]["name"], "patina");
        assert!(meta["io.modelcontextprotocol/clientCapabilities"].is_object());
        assert!(meta.get("patina/gateway").is_none());
    }
    let call = &seen[2].0;
    assert_eq!(call[NAME], "Get-Order");
    assert_eq!(
        call.get(AUTHORIZATION).and_then(|v| v.to_str().ok()),
        Some("Bearer fixture-bearer-token-2025")
    );
    server.abort();
}

#[tokio::test]
async fn an_input_required_result_is_refused() {
    let (url, _, server) = modern_server(true).await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    let result = session
        .call_result("Get-Order", &json!({"id":7}), json!(null), None, 4096)
        .await;
    assert!(matches!(result, Err(GatewayError::Protocol)));
    server.abort();
}

#[tokio::test]
async fn a_tool_call_streams_progress_and_counts_log_messages_before_its_result() {
    async fn mcp(body: Bytes) -> axum::response::Response {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let id = request["id"].clone();
        let result = match request["method"].as_str() {
            Some("server/discover") => json!({"resultType":"complete",
                "supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}}),
            Some("tools/call") => {
                let token = request["params"]["_meta"]["progressToken"].clone();
                let notice = |method: &str, params: Value| {
                    format!(
                        "data: {}\n\n",
                        json!({"jsonrpc":"2.0","method":method,"params":params})
                    )
                };
                let stream = [
                    notice("notifications/tools/list_changed", json!({})),
                    notice(
                        "notifications/progress",
                        json!({"progressToken": token, "progress": 1, "total": 2, "message": "halfway"}),
                    ),
                    notice(
                        "notifications/message",
                        json!({"level": "warning", "data": "private detail"}),
                    ),
                    notice(
                        "notifications/progress",
                        json!({"progressToken": token, "progress": 2, "total": 2}),
                    ),
                    format!(
                        "data: {}\n\n",
                        json!({"jsonrpc":"2.0","id":id,"result":{"resultType":"complete",
                            "content":[{"type":"text","text":"done"}]}})
                    ),
                ]
                .concat();
                return ([(CONTENT_TYPE, "text/event-stream")], stream).into_response();
            }
            _ => return StatusCode::BAD_REQUEST.into_response(),
        };
        Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/mcp", post(mcp)))
            .await
            .unwrap();
    });
    let mut session = external_session(&url);
    let progress = session.progress();
    let (changed, marked) = watch::channel(false);
    session.on_tools_changed(move || {
        changed.send_replace(true);
    });
    session.initialize().await.unwrap();
    let result = session
        .call_result("Slow", &json!({}), json!(null), None, 4096)
        .await
        .unwrap();
    assert!(result.contains("done"));
    assert_eq!(
        *progress.borrow(),
        Some(crate::mcp::Progress {
            progress: 2.0,
            total: Some(2.0),
            message: None
        })
    );
    assert_eq!(session.logged(), [("warning", 1)]);
    assert!(*marked.borrow());
    server.abort();
}

#[tokio::test]
async fn a_form_the_server_asks_for_is_answered_on_a_retry_with_its_state() {
    let (url, seen, server) = modern_server(true).await;
    let mut session = external_session(&url);
    session.answer_elicitation();
    session.initialize().await.unwrap();
    let CallRound::InputRequired(asked) = session
        .call_round("Get-Order", &json!({"id":7}), json!(null), 4096, None)
        .await
        .unwrap()
    else {
        panic!("the server asks first");
    };
    assert_eq!(asked.state.as_deref(), Some("round-1"));
    assert_eq!(asked.requests[0].0, "ask");
    let continuation = Continuation {
        answers: [(
            "ask".to_owned(),
            ElicitationAnswer::Accept {
                content: json!({"repo": "router"}).as_object().cloned(),
            },
        )]
        .into(),
        state: asked.state,
    };
    let CallRound::Complete(done) = session
        .call_round(
            "Get-Order",
            &json!({"id":7}),
            json!(null),
            4096,
            Some(&continuation),
        )
        .await
        .unwrap()
    else {
        panic!("the answered call completes");
    };
    assert_eq!(done.is_error, None);
    let seen = seen.lock().unwrap();
    let calls: Vec<&Value> = seen
        .iter()
        .filter(|(_, body)| body["method"] == "tools/call")
        .map(|(_, body)| body)
        .collect();
    assert_eq!(
        calls[0]["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"],
        json!({"elicitation": {"form": {}, "url": {}}})
    );
    assert_eq!(calls[1]["params"]["requestState"], "round-1");
    assert_eq!(
        calls[1]["params"]["inputResponses"],
        json!({"ask": {"action": "accept", "content": {"repo": "router"}}})
    );
    assert_eq!(calls[1]["params"]["arguments"], json!({"id":7}));
    drop(seen);
    server.abort();
}

#[tokio::test]
async fn a_session_that_cannot_answer_refuses_input_required_and_advertises_nothing() {
    let (url, seen, server) = modern_server(true).await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    let result = session
        .call_round("Get-Order", &json!({"id":7}), json!(null), 4096, None)
        .await;
    assert!(matches!(result, Err(GatewayError::Protocol)));
    let continuation = Continuation::default();
    let result = session
        .call_round(
            "Get-Order",
            &json!({}),
            json!(null),
            4096,
            Some(&continuation),
        )
        .await;
    assert!(matches!(result, Err(GatewayError::Policy)));
    let seen = seen.lock().unwrap();
    let call = seen
        .iter()
        .find(|(_, body)| body["method"] == "tools/call")
        .unwrap();
    assert_eq!(
        call.1["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"],
        json!({})
    );
    drop(seen);
    server.abort();
}

#[tokio::test]
async fn a_server_without_2026_07_28_falls_back_to_initialize() {
    let (url, seen, server) = recording_server().await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    session.close().await.unwrap();
    let seen = seen.lock().unwrap();
    let methods: Vec<_> = seen
        .iter()
        .filter(|(method, _, _)| method == Method::POST)
        .map(|(_, _, body)| serde_json::from_slice::<Value>(body).unwrap()["method"].clone())
        .collect();
    assert_eq!(
        methods,
        [
            json!("server/discover"),
            json!("initialize"),
            json!("notifications/initialized")
        ]
    );
    assert!(seen.iter().any(|(method, _, _)| method == Method::DELETE));
    server.abort();
}

/// A 2026-07-28 server that offers only resources and prompts, with two resource pages.
async fn content_server() -> (String, Recorded, tokio::task::JoinHandle<()>) {
    async fn mcp(
        State(seen): State<Recorded>,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::response::Response {
        let request: Value = serde_json::from_slice(&body).unwrap();
        seen.lock().unwrap().push((headers, request.clone()));
        let id = request["id"].clone();
        let params = &request["params"];
        let result = match request["method"].as_str() {
            Some("server/discover") => json!({"resultType":"complete",
                "supportedVersions":["2026-07-28"],"capabilities":{"resources":{},"prompts":{}}}),
            Some("resources/list") if params["cursor"].is_null() => json!({"resultType":"complete",
                "resources":[{"uri":"docs://guide","name":"guide","mimeType":"text/markdown",
                    "icons":[{"src":"https://x"}]}],"nextCursor":"2"}),
            Some("resources/list") => json!({"resultType":"complete",
                "resources":[{"uri":"docs://logo","name":"logo","mimeType":"image/png"}]}),
            Some("resources/templates/list") => json!({"resultType":"complete",
                "resourceTemplates":[{"uriTemplate":"docs://pages/{id}","name":"page"}]}),
            Some("resources/read") => json!({"resultType":"complete","contents":[
                {"uri": params["uri"], "mimeType":"text/markdown","text":"# Guide"}]}),
            Some("prompts/list") => json!({"resultType":"complete","prompts":[
                {"name":"triage","description":"Triage an issue",
                 "arguments":[{"name":"issue","required":true}]}]}),
            Some("prompts/get") => json!({"resultType":"complete","messages":[
                {"role":"user","content":{"type":"text",
                    "text": format!("Triage {}", params["arguments"]["issue"].as_str().unwrap())}},
                {"role":"assistant","content":[{"type":"resource_link","uri":"https://x.example"}]}]}),
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}})),
                )
                    .into_response();
            }
        };
        Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
    }

    let seen: Recorded = std::sync::Arc::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/mcp", post(mcp))
        .with_state(std::sync::Arc::clone(&seen));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, seen, server)
}

#[tokio::test]
async fn a_server_without_tools_still_lists_and_reads_resources_and_prompts() {
    let (url, seen, server) = content_server().await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    assert!(session.discover("docs").await.unwrap().is_empty());
    let catalog = session.list_resources().await.unwrap();
    assert_eq!(
        serde_json::to_value(&catalog).unwrap(),
        json!({"resources":[
            {"uri":"docs://guide","name":"guide","mimeType":"text/markdown"},
            {"uri":"docs://logo","name":"logo","mimeType":"image/png"}],
            "resourceTemplates":[{"uriTemplate":"docs://pages/{id}","name":"page"}]})
    );
    let read = session.read_resource("docs://guide", 4096).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&read).unwrap(),
        json!({"contents":[{"uri":"docs://guide","mimeType":"text/markdown","text":"# Guide"}]})
    );
    let prompts = session.list_prompts().await.unwrap();
    assert_eq!(prompts[0].name, "triage");
    assert!(prompts[0].arguments[0].required);
    let arguments = serde_json::Map::from_iter([("issue".to_owned(), json!("#42"))]);
    let prompt = session.get_prompt("triage", &arguments).await.unwrap();
    assert_eq!(
        prompt,
        "[user]\nTriage #42\n\n[assistant]\n[link to https://x.example, not read]"
    );
    session.close().await.unwrap();
    let seen = seen.lock().unwrap();
    let named: Vec<_> = seen
        .iter()
        .filter_map(|(headers, body)| {
            headers
                .get(NAME)
                .map(|name| (body["method"].clone(), name.to_str().unwrap().to_owned()))
        })
        .collect();
    assert_eq!(
        named,
        [
            (json!("resources/read"), "docs://guide".to_owned()),
            (json!("prompts/get"), "triage".to_owned())
        ]
    );
    server.abort();
}

#[test]
fn discover_answers_are_classified_by_era() {
    let reply = |value: Value| Ok::<_, GatewayError>(value);
    let modern = json!({"result":{"supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}}});
    let tools_only = Features {
        tools: true,
        ..Features::default()
    };
    assert_eq!(
        discovered_era(reply(modern), false).unwrap(),
        Era::Modern(tools_only)
    );
    let resources = json!({"result":{"supportedVersions":["2026-07-28"],
        "capabilities":{"resources":{},"prompts":{}}}});
    assert_eq!(
        discovered_era(reply(resources), false).unwrap(),
        Era::Modern(Features {
            tools: false,
            resources: true,
            prompts: true,
            tasks: false,
        })
    );
    let nothing = json!({"result":{"supportedVersions":["2026-07-28"],"capabilities":{}}});
    assert!(matches!(
        discovered_era(reply(nothing), false),
        Err(GatewayError::Protocol)
    ));
    let unknown = json!({"error":{"code":-32601,"message":"Method not found"}});
    assert_eq!(discovered_era(reply(unknown), true).unwrap(), Era::Legacy);
    let older = json!({"error":{"code":-32022,"data":{"supported":["2025-11-25"]}}});
    assert_eq!(discovered_era(reply(older), true).unwrap(), Era::Legacy);
    let none = json!({"error":{"code":-32022,"data":{"supported":["2027-01-01"]}}});
    assert!(matches!(
        discovered_era(reply(none), true),
        Err(GatewayError::Protocol)
    ));
    let mismatch = json!({"error":{"code":-32020,"message":"Header mismatch"}});
    assert!(matches!(
        discovered_era(reply(mismatch), true),
        Err(GatewayError::Protocol)
    ));
    assert_eq!(
        discovered_era(Err(GatewayError::Protocol), true).unwrap(),
        Era::Legacy
    );
    assert!(matches!(
        discovered_era(Err(GatewayError::ResponseWithheld), true),
        Err(GatewayError::ResponseWithheld)
    ));
}

#[test]
fn header_values_outside_visible_ascii_use_the_base64_sentinel() {
    assert_eq!(header_text("Get-Order").unwrap(), "Get-Order");
    assert_eq!(header_text("sipariş").unwrap(), "=?base64?c2lwYXJpxZ8=?=");
    assert_eq!(header_text(" padded").unwrap(), "=?base64?IHBhZGRlZA==?=");
}

#[test]
fn gateway_hmac_matches_patina_domain_and_exact_bytes() {
    let body = br#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"List-Records","arguments":{}}}"#;
    assert_eq!(
        signature(TOKEN, body).unwrap(),
        "f5d8e862e5321f60ef22d23c2a0ad523bfa7fff14bc014e6a3b55b2a9f16ac26"
    );
    assert_ne!(
        signature(TOKEN, &body[1..]).unwrap(),
        signature(TOKEN, body).unwrap()
    );
}

#[tokio::test]
async fn gateway_pins_connection_and_never_follows_redirects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = Router::new()
        .route("/mcp", post(|| async { Redirect::temporary("/leaked") }))
        .route("/leaked", post(|| async { StatusCode::UNAUTHORIZED }));
    let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
    let url = Url::parse(&format!("http://gateway.invalid:{}/mcp", address.port())).unwrap();
    let client = client_builder()
        .resolve_to_addrs("gateway.invalid", &[address])
        .build()
        .unwrap();
    let mut session = Session::new(
        Endpoint::ApplicationGateway,
        client,
        url.clone(),
        TOKEN,
        super::super::DISCOVERY_BYTES,
    )
    .unwrap();
    assert!(matches!(
        session.initialize().await,
        Err(GatewayError::Transport)
    ));
    assert!(matches!(
        Session::connect(Endpoint::ApplicationGateway, url.as_str(), TOKEN, 1024).await,
        Err(GatewayError::Transport)
    ));
    server.abort();
}

#[tokio::test]
async fn gateway_rejects_repeated_pages_and_parses_retry_after() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let service = Router::new()
        .route(
            "/mcp",
            post(|Json(request): Json<Value>| async move {
                let result = match request["method"].as_str() {
                    Some("initialize") => {
                        json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},
                    "serverInfo":{"name":"test","version":"1"}})
                    }
                    Some("notifications/initialized") => {
                        return StatusCode::ACCEPTED.into_response();
                    }
                    _ => json!({"tools":[],"nextCursor":"loop"}),
                };
                Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result})).into_response()
            }),
        )
        .route(
            "/delta",
            post(|| async { (StatusCode::TOO_MANY_REQUESTS, [(RETRY_AFTER, "2")]) }),
        )
        .route(
            "/date",
            post(|| async {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [(
                        RETRY_AFTER,
                        httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(30)),
                    )],
                )
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
    let connect = |path| {
        Session::new(
            Endpoint::ApplicationGateway,
            client_builder().build().unwrap(),
            Url::parse(&format!("{url}/{path}")).unwrap(),
            TOKEN,
            super::super::DISCOVERY_BYTES,
        )
        .unwrap()
    };
    let mut session = connect("mcp");
    session.initialize().await.unwrap();
    assert!(matches!(
        session.discover("test").await,
        Err(GatewayError::Protocol)
    ));
    assert!(
        matches!(connect("delta").initialize().await, Err(GatewayError::RateLimited(Some(delay))) if delay == Duration::from_secs(2))
    );
    assert!(
        matches!(connect("date").initialize().await, Err(GatewayError::RateLimited(Some(delay))) if delay > Duration::from_secs(20))
    );
    server.abort();
}

#[tokio::test]
#[ignore = "requires a local server-everything@2025.12.18 Streamable HTTP server"]
async fn gateway_reference_everything_transport() {
    let url = std::env::var("MCP_EVERYTHING_TEST_URL").unwrap();
    let url = Url::parse(&url).unwrap();
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut session = Session::new(
            Endpoint::ApplicationGateway,
            client_builder().build().unwrap(),
            url,
            TOKEN,
            super::super::DISCOVERY_BYTES,
        )
        .unwrap();
        session.initialize().await.unwrap();
        let tools = session.discover("everything").await.unwrap();
        assert!(tools.iter().any(|(name, _)| name == "echo"));
        let result = session
            .call(
                "echo",
                &json!({"message":"reference-tool-test"}),
                json!({}),
                None,
                1024,
            )
            .await
            .unwrap();
        assert!(result.contains("reference-tool-test"));
        session.close().await.unwrap();
    })
    .await
    .unwrap();
}

/// A 2026-07-28 server with the Tasks extension: a call becomes task `t-1` only when the
/// client declared the extension, except `Unasked`, which returns one regardless.
async fn task_server() -> (String, Recorded, tokio::task::JoinHandle<()>) {
    async fn mcp(
        State(seen): State<Recorded>,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::response::Response {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let answered = {
            let mut seen = seen.lock().unwrap();
            seen.push((headers, request.clone()));
            seen.iter()
                .any(|(_, body)| body["method"] == "tasks/update")
        };
        let id = request["id"].clone();
        let params = &request["params"];
        let declared = params["_meta"]["io.modelcontextprotocol/clientCapabilities"]["extensions"]
            ["io.modelcontextprotocol/tasks"]
            .is_object();
        let task = |status: &str| {
            json!({"taskId":"t-1","status":status,"pollIntervalMs":500,"ttlMs":60000,
                "createdAt":"2026-12-09T10:00:00Z","lastUpdatedAt":"2026-12-09T10:00:01Z",
                "statusMessage":"step\u{202E} one"})
        };
        let result = match request["method"].as_str() {
            Some("server/discover") => json!({"resultType":"complete",
                "supportedVersions":["2026-07-28"],
                "capabilities":{"tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}}}),
            Some("tools/call") if declared || params["name"] == "Unasked" => {
                let mut created = task("working");
                created["resultType"] = json!("task");
                created
            }
            Some("tools/call") => {
                json!({"resultType":"complete","content":[{"type":"text","text":"now"}]})
            }
            Some("tasks/get") if params["taskId"] != "t-1" => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32602,"message":"Task not found"}})),
                )
                    .into_response();
            }
            Some("tasks/get") if answered => {
                let mut done = task("completed");
                done["result"] = json!({"content":[{"type":"text","text":"done"}]});
                done
            }
            Some("tasks/get") => {
                let mut asking = task("input_required");
                asking["inputRequests"] = json!({"ask":{"method":"elicitation/create","params":{
                    "mode":"form","message":"Which repository?",
                    "requestedSchema":{"type":"object","properties":{"repo":{"type":"string"}}}}}});
                asking
            }
            Some("tasks/update" | "tasks/cancel") => json!({"resultType":"complete"}),
            _ => return StatusCode::BAD_REQUEST.into_response(),
        };
        Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
    }

    let seen: Recorded = std::sync::Arc::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/mcp", post(mcp))
        .with_state(std::sync::Arc::clone(&seen));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, seen, server)
}

async fn task_session(url: &str) -> Session {
    let mut session = external_session(url);
    session.enable_tasks();
    session.initialize().await.unwrap();
    session
}

#[tokio::test]
async fn a_tool_call_that_becomes_a_task_is_polled_answered_and_finished_from_a_new_session() {
    let (url, seen, server) = task_server().await;
    let mut session = task_session(&url).await;
    let CallRound::Task(task) = session
        .call_round("Build", &json!({}), json!(null), 4096, None)
        .await
        .unwrap()
    else {
        panic!("the server turns the call into a task");
    };
    assert_eq!(task.task_id, "t-1");
    assert_eq!(task.status, TaskStatus::Working);
    assert_eq!(task.status_message.as_deref(), Some("step  one"));
    drop(session);

    let mut later = task_session(&url).await;
    let TaskState::InputRequired(asked) = later.get_task("t-1", None, 4096).await.unwrap().state
    else {
        panic!("the task asks the end user");
    };
    assert_eq!(asked[0].0, "ask");
    let answers = [(
        "ask".to_owned(),
        ElicitationAnswer::Accept {
            content: json!({"repo": "router"}).as_object().cloned(),
        },
    )]
    .into();
    later.update_task("t-1", &answers, 4096).await.unwrap();
    let TaskState::Completed(done) = later.get_task("t-1", None, 4096).await.unwrap().state else {
        panic!("the answered task completes");
    };
    assert_eq!(done.is_error, None);
    later.cancel_task("t-1", 4096).await.unwrap();
    server.abort();

    let seen = seen.lock().unwrap();
    let call = seen
        .iter()
        .find(|(_, body)| body["method"] == "tools/call")
        .unwrap();
    let meta = &call.1["params"]["_meta"];
    assert!(
        meta["io.modelcontextprotocol/clientCapabilities"]["extensions"]
            ["io.modelcontextprotocol/tasks"]
            .is_object()
    );
    assert!(
        meta.get("progressToken").is_none(),
        "a task reports no progress notifications"
    );
    let task_calls: Vec<_> = seen
        .iter()
        .filter(|(_, body)| {
            body["method"]
                .as_str()
                .is_some_and(|m| m.starts_with("tasks/"))
        })
        .collect();
    assert_eq!(task_calls.len(), 4);
    for (headers, body) in task_calls {
        assert_eq!(headers[NAME], "t-1");
        assert_eq!(headers[METHOD], body["method"].as_str().unwrap());
    }
    let update = seen
        .iter()
        .find(|(_, body)| body["method"] == "tasks/update")
        .unwrap();
    assert_eq!(
        update.1["params"]["inputResponses"],
        json!({"ask": {"action": "accept", "content": {"repo": "router"}}})
    );
}

#[tokio::test]
async fn tasks_are_used_only_when_asked_and_a_lost_task_is_told_apart() {
    let (url, seen, server) = task_server().await;
    let mut session = task_session(&url).await;
    assert!(matches!(
        session.get_task("gone", None, 4096).await,
        Err(GatewayError::TaskNotFound)
    ));

    let mut plain = external_session(&url);
    plain.initialize().await.unwrap();
    let CallRound::Complete(_) = plain
        .call_round("Build", &json!({}), json!(null), 4096, None)
        .await
        .unwrap()
    else {
        panic!("without the extension the call completes at once");
    };
    assert!(matches!(
        plain
            .call_round("Unasked", &json!({}), json!(null), 4096, None)
            .await,
        Err(GatewayError::Protocol)
    ));
    assert!(matches!(
        plain.get_task("t-1", None, 4096).await,
        Err(GatewayError::Policy)
    ));
    server.abort();
    let seen = seen.lock().unwrap();
    let plain_call = seen
        .iter()
        .find(|(_, body)| body["method"] == "tools/call")
        .unwrap();
    assert_eq!(
        plain_call.1["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"],
        json!({})
    );
}

async fn protocol_fixture(
    State(protocol): State<&'static str>,
    Json(message): Json<Value>,
) -> impl IntoResponse {
    let id = message["id"].clone();
    match message["method"].as_str() {
        Some("server/discover") => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": "Method not found"},
        }))
        .into_response(),
        Some("initialize") => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": protocol,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "legacy-external", "version": "1.0"},
            },
        }))
        .into_response(),
        Some("notifications/initialized") => StatusCode::ACCEPTED.into_response(),
        Some("tools/list") => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": [{
                    "name": "ping",
                    "description": "Plain 2025-03-26 tool without title or outputSchema",
                    "inputSchema": {"type": "object"},
                }],
            },
        }))
        .into_response(),
        Some("tools/call") => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "content": [{"type": "text", "text": "pong"}],
            },
        }))
        .into_response(),
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

#[tokio::test]
async fn external_mcp_accepts_2025_03_26_and_rejects_unknown_versions() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/mcp", post(protocol_fixture))
        .with_state("2025-03-26");
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mut external = Session::new(
        Endpoint::External,
        client_builder().build().unwrap(),
        Url::parse(&url).unwrap(),
        TOKEN,
        super::super::DISCOVERY_BYTES,
    )
    .unwrap();
    external.initialize().await.unwrap();
    let tools = external.discover("legacy").await.unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].0, "ping");
    assert_eq!(tools[0].1["readOnly"], false);
    assert!(tools[0].1["outputSchema"].is_null());
    let output = external
        .call("ping", &json!({}), json!({}), None, 1024)
        .await
        .unwrap();
    assert!(output.contains("pong"));

    let mut gateway_session = Session::new(
        Endpoint::ApplicationGateway,
        client_builder().build().unwrap(),
        Url::parse(&url).unwrap(),
        TOKEN,
        super::super::DISCOVERY_BYTES,
    )
    .unwrap();
    assert!(matches!(
        gateway_session.initialize().await,
        Err(GatewayError::Protocol)
    ));
    server.abort();

    let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_url = format!("http://{}/mcp", bad_listener.local_addr().unwrap());
    let bad_app = Router::new()
        .route("/mcp", post(protocol_fixture))
        .with_state("2024-11-05");
    let bad_server = tokio::spawn(async move { axum::serve(bad_listener, bad_app).await.unwrap() });
    let mut rejected = Session::new(
        Endpoint::External,
        client_builder().build().unwrap(),
        Url::parse(&bad_url).unwrap(),
        TOKEN,
        super::super::DISCOVERY_BYTES,
    )
    .unwrap();
    assert!(matches!(
        rejected.initialize().await,
        Err(GatewayError::Protocol)
    ));
    bad_server.abort();
}
