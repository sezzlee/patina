use std::{net::SocketAddr, time::SystemTime};

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::HeaderMap,
    response::{IntoResponse, Redirect},
    routing::{get, post},
};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::{
    StatusCode,
    header::{AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER},
};
use sha2::Sha256;
use tokio::{net::TcpListener, sync::watch};
use zeroize::Zeroizing;

use super::*;
use super::{
    notices::{LOG_LEVELS, Notices, PROGRESS_MESSAGE_CHARS},
    response::parse_value,
    transport::{DOMAIN, SESSION, SIGNATURE, signature},
};
use crate::mcp::{CallRound, Continuation, ElicitationAnswer, TaskState, TaskStatus};

mod addresses;
mod capabilities;
mod external_sessions;
mod gateway_transport;
mod modern_calls;
mod protocol_versions;
mod responses;
mod signed_gateway;
mod tasks;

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

type Recorded = std::sync::Arc<std::sync::Mutex<Vec<(HeaderMap, Value)>>>;
