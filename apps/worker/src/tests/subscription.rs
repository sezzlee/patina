use std::{
    future::Future,
    sync::{Arc, atomic::AtomicUsize},
};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use http_body_util::{BodyExt as _, Full};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use patina_contracts::{admin::SubscriptionProvider, v1::ReasoningEffort};
use patina_providers::antigravity::AntigravityAuth;
use patina_providers::chatgpt::{ChatGptAuth, ChatGptBackend};
use patina_providers::claude::ClaudeAuth;
use patina_store::admin::subscriptions::{SubmitLoginCallback, submit_login_callback};
use patina_store::subscriptions::{
    SignInUpdate, SubscriptionChore, SubscriptionMetadata, claim_subscription_chore,
    record_subscription_refresh, release_subscription_chore,
};
use patina_tools::NoTools;
use tokio::{net::TcpListener, task::JoinHandle, time::sleep};

use super::*;
use crate::{agent::ModelSource, subscriptions::SubscriptionSource};
use patina_worker::{SubscriptionKeeper, SubscriptionKey};

mod admission;
mod antigravity;
mod cooldown;
mod keeper;
mod paste_login;
mod rejection;
mod rotation;

pub(crate) struct Server {
    pub(crate) base: String,
    task: JoinHandle<()>,
}

impl Server {
    pub(super) async fn start(
        reply: impl Fn(Request<()>, Bytes) -> Response<Full<Bytes>> + Send + Sync + 'static,
    ) -> Self {
        Self::start_async(move |request, body| std::future::ready(reply(request, body))).await
    }

    pub(super) async fn start_async<F, Fut>(reply: F) -> Self
    where
        F: Fn(Request<()>, Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Response<Full<Bytes>>> + Send,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self::serve(listener, reply)
    }

    pub(crate) fn serve<F, Fut>(listener: TcpListener, reply: F) -> Self
    where
        F: Fn(Request<()>, Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Response<Full<Bytes>>> + Send,
    {
        let base = format!("http://{}", listener.local_addr().unwrap());
        let reply = Arc::new(reply);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let reply = Arc::clone(&reply);
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        let reply = Arc::clone(&reply);
                        async move {
                            let (parts, body) = request.into_parts();
                            let body = body.collect().await?.to_bytes();
                            Ok::<_, hyper::Error>(reply(Request::from_parts(parts, ()), body).await)
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self { base, task }
    }

    async fn backend(access: String) -> Self {
        Self::start(move |request, _| {
            if request.uri().path() != "/responses"
                || request
                    .headers()
                    .get("authorization")
                    .is_none_or(|header| header.as_bytes() != format!("Bearer {access}").as_bytes())
                || request
                    .headers()
                    .get("chatgpt-account-id")
                    .is_none_or(|header| header != "test-account")
            {
                return response(StatusCode::BAD_REQUEST, "application/json", "{}");
            }
            success_response()
        })
        .await
    }

    fn client(&self) -> ChatGptBackend {
        ChatGptBackend::with_backend(&self.base).unwrap()
    }
}

pub(super) fn success_response() -> Response<Full<Bytes>> {
    response(
        StatusCode::OK,
        "text/event-stream",
        concat!(
            "data: {\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":\"Hello\"}\n\n",
            "data: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"id\":\"resp_1\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-5.5\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"total_tokens\":3}}}\n\n",
        ),
    )
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) fn response(
    status: StatusCode,
    content_type: &str,
    body: impl Into<Bytes>,
) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", content_type)
        .body(Full::new(body.into()))
        .unwrap()
}

fn jwt(expires: DateTime<Utc>) -> String {
    let claims = json!({
        "exp": expires.timestamp(),
        "https://api.openai.com/auth": {"chatgpt_account_id": "test-account"},
    });
    format!("e30.{}.fixture", URL_SAFE_NO_PAD.encode(claims.to_string()))
}

async fn subscription(expiry: DateTime<Utc>) -> TestResult<(Fixture, Arc<SubscriptionKey>, Uuid)> {
    let fixture = Fixture::new(Some("chatgpt:")).await?;
    let key = test_key()?;
    let plaintext = json!({
        "tokens": {
            "access_token": jwt(expiry),
            "refresh_token": "original-refresh",
            "id_token": "original-id",
            "account_id": "test-account",
            "future_token_field": ["keep me"],
        },
        "last_refresh": "2026-01-01T00:00:00Z",
        "future_root_field": {"keep": true},
    });
    let sealed = key.seal(&fixture.profile.0, plaintext.to_string().as_bytes())?;
    let id = query_scalar(
        "INSERT INTO subscription_account
            (name, provider, status, sealed_auth, access_expires_at, provider_account_id, refreshed_at)
         VALUES ($1, 'chatgpt', 'active', $2, $3, 'test-account', clock_timestamp())
         RETURNING id",
    )
    .bind(&fixture.profile.0)
    .bind(sealed)
    .bind(expiry)
    .fetch_one(&fixture.pool)
    .await?;
    Ok((fixture, key, id))
}

pub(super) async fn run_subscription(
    fixture: &Fixture,
    worker: Worker,
    run: RunId,
    while_running: impl std::future::Future<Output = TestResult>,
) -> TestResult<RunRow> {
    let stop = CancellationToken::new();
    let task = tokio::spawn(worker.for_application(fixture.app).run(stop.clone()));
    let result = timeout(Duration::from_secs(15), async {
        while_running.await?;
        loop {
            let row = fixture.snapshot(run).await?;
            if matches!(row.status.as_str(), "succeeded" | "failed" | "cancelled") {
                break Ok::<_, Box<dyn Error>>(row);
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    stop.cancel();
    task.await??;
    result?
}

async fn assert_subscription_success(
    fixture: &Fixture,
    run: RunId,
    row: RunRow,
    expected_tokens: (i32, i32),
) -> TestResult {
    assert_eq!(
        row.status, "succeeded",
        "failure {:?}, attention {:?}",
        row.failure_code, row.attention
    );
    assert_eq!(row.result, Some(json!({"kind":"text","text":"Hello"})));
    assert_eq!(
        row.input_tokens.zip(row.output_tokens),
        Some(expected_tokens)
    );
    let events = fixture.events(run).await?;
    assert_eq!(events.last().unwrap().1, "run.succeeded");
    assert!(events.iter().any(|(_, kind, _)| kind == "usage.reported"));
    assert!(
        events
            .iter()
            .any(|(_, kind, payload)| kind == "text.delta" && payload["delta"] == "Hello")
    );
    Ok(())
}

#[tokio::test]
async fn subscription_delegate_preserves_the_private_request_prefix() -> TestResult {
    let (fixture, key, _) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    fixture
        .neutral(json!({"delegate":true,"callModels":["scripted"]}))
        .await?;
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&requests);
    let backend=Server::start(move |_,body| {
            let mut calls=captured.lock().unwrap();
            calls.push(String::from_utf8(body.to_vec()).unwrap());
            if calls.len()==1 {
                response(StatusCode::OK,"text/event-stream", "data: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"id\":\"resp_first\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-5.5\",\"output\":[{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"delegate\",\"arguments\":\"{\\\"task\\\":\\\"solve\\\"}\"}],\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"total_tokens\":3}}}\n\n")
            } else if calls.len()==2 {
                let history=include_str!("../../../../crates/providers/tests/fixtures/responses-history.sse")
                    .replace("lookup","search_tools").replace("city","query");
                response(StatusCode::OK,"text/event-stream",history)
            } else { success_response() }
        }).await;
    let run = fixture.enqueue(30_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let row = run_subscription(&fixture, worker, run, async { Ok(()) }).await?;
    assert_eq!(row.status, "succeeded");
    let calls = requests.lock().unwrap();
    assert_eq!(calls.len(), 4);
    let first: Value = serde_json::from_str(&calls[1])?;
    let second: Value = serde_json::from_str(&calls[2])?;
    for field in ["instructions", "tools", "prompt_cache_key"] {
        assert_eq!(first[field], second[field]);
    }
    let prior = first["input"].as_array().unwrap();
    let input = second["input"].as_array().unwrap();
    assert_eq!(
        serde_json::to_vec(&input[..prior.len()])?,
        serde_json::to_vec(prior)?
    );
    let output = &input[prior.len()..];
    assert_eq!(output[0]["id"], "rs_order");
    assert_eq!(output[0]["encrypted_content"], "opaque-responses");
    assert_eq!(output[1]["id"], "fc_order");
    assert_eq!(output[2]["id"], "msg_order");
    assert_eq!(output[3]["type"], "function_call_output");
    assert_eq!(output[3]["call_id"], "call_order");
    assert!(calls[3].contains("Hello"));
    assert_eq!((row.input_tokens, row.output_tokens), (Some(16), Some(7)));
    Ok(())
}

#[tokio::test]
async fn subscription_run_uses_chatgpt_backend_and_records_usage() -> TestResult {
    let expires = Utc::now() + chrono::Duration::hours(1);
    let (fixture, key, _) = subscription(expires).await?;
    let backend = Server::backend(jwt(expires)).await;
    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let row = run_subscription(&fixture, worker, run, async { Ok(()) }).await?;
    assert_subscription_success(&fixture, run, row, (2, 1)).await
}

async fn wait_for_refresh_request(fixture: &Fixture, id: Uuid) -> TestResult {
    while !query_scalar::<_, bool>(
        "SELECT refresh_requested_at IS NOT NULL FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?
    {
        sleep(Duration::from_millis(25)).await;
    }
    Ok(())
}

async fn refresh_issuer(access: String) -> (Server, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let captured = Arc::clone(&calls);
    let issuer = Server::start(move |request, _| {
        assert_eq!(request.uri().path(), "/oauth/token");
        captured.fetch_add(1, Ordering::Relaxed);
        response(
            StatusCode::OK,
            "application/json",
            json!({"access_token": access, "refresh_token": "new-refresh", "expires_in": 3600})
                .to_string(),
        )
    })
    .await;
    (issuer, calls)
}

fn antigravity_stream() -> Response<Full<Bytes>> {
    let chunks = [
        json!({"response": {
            "candidates": [{"content": {"role": "model", "parts": [{"text": "Hello"}]}}],
        }}),
        json!({"response": {
            "candidates": [{
                "content": {"role": "model", "parts": [{"text": ""}]},
                "finishReason": "STOP",
            }],
            "usageMetadata": {"promptTokenCount": 2, "candidatesTokenCount": 1, "totalTokenCount": 3},
        }}),
    ];
    let body: String = chunks
        .iter()
        .map(|chunk| ["data: ", &chunk.to_string(), "\n\n"].concat())
        .collect();
    response(StatusCode::OK, "text/event-stream", body)
}

pub(super) fn claude_stream() -> Response<Full<Bytes>> {
    let events = [
        json!({"type": "message_start", "message": {
            "id": "msg_test", "type": "message", "role": "assistant", "model": "claude-sonnet-4-6",
            "content": [], "usage": {
                "input_tokens": 2, "output_tokens": 0,
                "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0
            },
        }}),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hello"}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 1}}),
        json!({"type": "message_stop"}),
    ];
    let body: String = events
        .iter()
        .map(|event| {
            [
                "event: ",
                event["type"].as_str().unwrap(),
                "\ndata: ",
                &event.to_string(),
                "\n\n",
            ]
            .concat()
        })
        .collect();
    response(StatusCode::OK, "text/event-stream", body)
}

fn backends(
    chatgpt: patina_providers::chatgpt::ChatGptBackend,
) -> crate::subscriptions::SubscriptionBackends {
    crate::subscriptions::SubscriptionBackends {
        codex_domain_filters: true,
        chatgpt,
        antigravity: patina_providers::antigravity::AntigravityBackend::new().unwrap(),
        claude: patina_providers::claude::ClaudeBackend::new().unwrap(),
    }
}

pub(super) fn mock_backends(server: &Server) -> crate::subscriptions::SubscriptionBackends {
    crate::subscriptions::SubscriptionBackends {
        codex_domain_filters: true,
        chatgpt: server.client(),
        antigravity: patina_providers::antigravity::AntigravityBackend::with_test_bases(&[
            &server.base
        ])
        .unwrap(),
        claude: patina_providers::claude::ClaudeBackend::with_test_base(&server.base).unwrap(),
    }
}

pub(super) fn test_key() -> TestResult<Arc<SubscriptionKey>> {
    let secret = Uuid::new_v4().simple().to_string().repeat(2);
    Ok(Arc::new(SubscriptionKey::parse(&format!("test:{secret}"))?))
}

#[tokio::test]
async fn codex_without_domain_filters_keeps_restricted_fetch_only() -> TestResult {
    for (restricted, disabled) in [(true, true), (false, true), (true, false)] {
        let (f, key, _) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let captured = bodies.clone();
        let server = Server::start(move |_, body| {
            captured
                .lock()
                .unwrap()
                .push(serde_json::from_slice::<Value>(&body).unwrap());
            success_response()
        })
        .await;
        let policy = json!({"version":1,"tools":{"native":"none","gateway":{"mode":"allowlist","tools":[]},"webSearch":{"mode":"live","domains":["example.com"]}}});
        let run = f
            .enqueue_with_policy(60000, restricted.then_some(&policy))
            .await?;
        let mut clients = backends(server.client());
        clients.codex_domain_filters = crate::codex_domain_filters(|name| {
            assert_eq!(name, "CODEX_SUPPORTS_WEB_SEARCH_DOMAIN_FILTERS");
            if disabled {
                Ok("false".into())
            } else {
                Err(std::env::VarError::NotPresent)
            }
        })?;
        let worker = f.worker().with_subscription(key, clients);
        let row = run_subscription(&f, worker, run, async { Ok(()) }).await?;
        assert_eq!(row.status, "succeeded");
        let calls = bodies.lock().unwrap();
        let tools = calls[0]["tools"].as_array().unwrap();
        assert!(tools.iter().any(|tool| tool["name"] == "web_fetch"));
        let search = tools.iter().find(|tool| tool["type"] == "web_search");
        assert_eq!(search.is_some(), !restricted || !disabled);
        if restricted && !disabled {
            assert_eq!(
                search.unwrap()["filters"]["allowed_domains"],
                json!(["example.com"])
            );
        }
    }
    Ok(())
}
