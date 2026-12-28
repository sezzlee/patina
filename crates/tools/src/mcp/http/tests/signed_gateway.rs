use super::*;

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
                        "x".repeat(crate::mcp::RESULT_BYTES)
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
            crate::mcp::DISCOVERY_BYTES,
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
