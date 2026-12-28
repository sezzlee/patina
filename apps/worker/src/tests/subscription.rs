// file-length-exemption: Subscription runs and keeper tests share mock issuers and backends to exercise token rotation.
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

#[tokio::test]
async fn subscription_run_uses_antigravity_backend_and_records_usage() -> TestResult {
    let expires = Utc::now() + chrono::Duration::hours(1);
    let fixture = Fixture::new(Some("antigravity:")).await?;
    let key = test_key()?;
    let plaintext = json!({
        "access_token": "antigravity-access",
        "refresh_token": "antigravity-refresh",
        "expires_at": expires,
        "project_id": "test-project",
    });
    let sealed = key.seal(&fixture.profile.0, plaintext.to_string().as_bytes())?;
    query(
        "INSERT INTO subscription_account
            (name, provider, status, sealed_auth, access_expires_at, provider_account_id, refreshed_at)
         VALUES ($1, 'antigravity', 'active', $2, $3, 'test-project', clock_timestamp())",
    )
    .bind(&fixture.profile.0)
    .bind(sealed)
    .bind(expires)
    .execute(&fixture.pool)
    .await?;
    let server = Server::start(|request, body| {
        let envelope: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        if request.uri().path() != "/v1internal:streamGenerateContent"
            || request
                .headers()
                .get("authorization")
                .is_none_or(|header| header != "Bearer antigravity-access")
            || envelope["project"] != "test-project"
        {
            return response(StatusCode::BAD_REQUEST, "application/json", "{}");
        }
        antigravity_stream()
    })
    .await;
    let run = fixture.enqueue(10_000).await?;
    let unavailable =
        Server::start(|_, _| response(StatusCode::SERVICE_UNAVAILABLE, "application/json", "{}"))
            .await;
    let mut backends = mock_backends(&server);
    backends.antigravity = patina_providers::antigravity::AntigravityBackend::with_test_bases(&[
        &unavailable.base,
        &server.base,
    ])?;
    let worker = fixture.worker().with_subscription(key, backends);
    let row = run_subscription(&fixture, worker, run, async { Ok(()) }).await?;
    let tree = patina_store::evidence::tree(
        &fixture.pool,
        patina_store::evidence::Access::Operator(fixture.app),
        run.0,
    )
    .await?
    .unwrap();
    assert_eq!(tree.totals[0].model_calls, 2);
    assert_eq!(tree.totals[0].generations, Some(1));
    assert_eq!(tree.totals[0].input_tokens, Some(2));
    assert!(tree.totals[0].cost_usd.is_none());
    let chat = tree
        .spans
        .iter()
        .find(|s| s.name == "chat" && s.attributes["patina.transport.retries"].is_array())
        .ok_or("no retry recorded")?;
    assert_eq!(
        chat.attributes["patina.transport.retries"],
        json!(["http_503"])
    );
    assert_subscription_success(&fixture, run, row, (2, 1)).await
}

const ANTIGRAVITY_FAMILIES: [(&str, &[&str]); 2] = [
    ("gemini-4-neon", &["low", "medium", "high", "xhigh"]),
    ("gemini-4-carbon", &["low", "medium", "high"]),
];

async fn antigravity_family_run(
    model: &str,
    effort: Option<ReasoningEffort>,
) -> TestResult<Option<(RunRow, Vec<Value>)>> {
    let expires = Utc::now() + chrono::Duration::hours(1);
    let fixture = Fixture::new(Some("antigravity:")).await?;
    let key = test_key()?;
    let sealed = key.seal(
        &fixture.profile.0,
        json!({
            "access_token": "antigravity-access",
            "refresh_token": "antigravity-refresh",
            "expires_at": expires,
            "project_id": "test-project",
        })
        .to_string()
        .as_bytes(),
    )?;
    let catalog: Vec<Value> = ANTIGRAVITY_FAMILIES
        .iter()
        .map(|(id, efforts)| json!({"id": id, "displayName": null, "efforts": efforts, "quota": null}))
        .collect();
    query(
        "INSERT INTO subscription_account
            (name, provider, status, sealed_auth, access_expires_at, provider_account_id,
             refreshed_at, models)
         VALUES ($1, 'antigravity', 'active', $2, $3, 'test-project', clock_timestamp(), $4)",
    )
    .bind(&fixture.profile.0)
    .bind(sealed)
    .bind(expires)
    .bind(Value::Array(catalog))
    .execute(&fixture.pool)
    .await?;
    query("UPDATE profile_revision SET settings = settings || $2 WHERE profile_id = $1 AND revision = 1")
        .bind(&fixture.profile.0)
        .bind(json!({
            "model": model,
            "allowedReasoningEfforts": ["none", "minimal", "low", "medium", "high", "xhigh"],
        }))
        .execute(&fixture.pool)
        .await?;
    let sent = Arc::new(Mutex::new(Vec::new()));
    let server = Server::start({
        let sent = Arc::clone(&sent);
        move |request, body| {
            if request.uri().path() == "/v1internal:streamGenerateContent" {
                sent.lock()
                    .unwrap()
                    .push(serde_json::from_slice(&body).unwrap_or_default());
            }
            antigravity_stream()
        }
    })
    .await;
    let session = fixture.session().await?;
    query("UPDATE subscription_account SET models='[]' WHERE provider='antigravity' AND name=$1")
        .bind(&fixture.profile.0)
        .execute(&fixture.pool)
        .await?;
    let outcome = fixture
        .submit_with_options(
            session,
            10_000,
            "run",
            "hi",
            patina_store::runs::RunOptions {
                reasoning_effort: effort,
                ..Default::default()
            },
        )
        .await?;
    let run = match outcome {
        AcceptRunOutcome::Accepted(run) => run,
        AcceptRunOutcome::UnsupportedFeature(patina_store::UnsupportedFeature::ReasoningEffort) => {
            return Ok(None);
        }
        _ => return Err("could not enqueue worker test run".into()),
    };
    let worker = fixture
        .worker()
        .with_subscription(key, mock_backends(&server));
    let row = run_subscription(&fixture, worker, run.run.id, async { Ok(()) }).await?;
    let sent = sent.lock().unwrap().clone();
    Ok(Some((row, sent)))
}

#[tokio::test]
async fn an_antigravity_family_runs_the_variant_its_effort_names() -> TestResult {
    let cases = [
        (
            "gemini-4-neon",
            Some(ReasoningEffort::Medium),
            "gemini-4-neon-medium",
        ),
        (
            "gemini-4-neon",
            Some(ReasoningEffort::Xhigh),
            "gemini-4-neon-xhigh",
        ),
        ("gemini-4-neon", None, "gemini-4-neon-high"),
        ("gemini-4-neon-low", None, "gemini-4-neon-low"),
        ("gemini-3-pro", Some(ReasoningEffort::Low), "gemini-3-pro"),
    ];
    for (model, effort, expected) in cases {
        let label = format!("{model} {:?}", effort.map(ReasoningEffort::as_str));
        let (row, sent) = antigravity_family_run(model, effort)
            .await?
            .ok_or("valid variant refused")?;
        assert_eq!(row.status, "succeeded", "{label}");
        assert_eq!(sent.len(), 1, "{label}");
        assert_eq!(sent[0]["model"], expected, "{label}");
    }
    Ok(())
}

#[tokio::test]
async fn an_antigravity_family_fails_an_effort_it_does_not_offer_without_a_request() -> TestResult {
    let cases = [
        ("gemini-4-carbon", ReasoningEffort::Xhigh),
        ("gemini-4-neon", ReasoningEffort::None),
        ("gemini-4-neon", ReasoningEffort::Minimal),
    ];
    for (model, effort) in cases {
        let label = format!("{model} {}", effort.as_str());
        assert!(
            antigravity_family_run(model, Some(effort)).await?.is_none(),
            "{label}"
        );
    }
    Ok(())
}

async fn retry_after_run(header: String, deadline: i32, automatic: bool) -> TestResult {
    let (fixture, key, account) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let server_calls = Arc::clone(&calls);
    let backend = Server::start(move |request, _| {
        assert_eq!(request.uri().path(), "/responses");
        if server_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .header("Retry-After", &header)
                .body(Full::new(Bytes::new()))
                .unwrap()
        } else {
            success_response()
        }
    })
    .await;
    let run = fixture.enqueue(deadline).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let started = std::time::Instant::now();
    let row = run_subscription(&fixture, worker, run, async {
        if !automatic {
            loop {
                if fixture
                    .events(run)
                    .await?
                    .iter()
                    .any(|(_, _, e)| e["limit"]["reason"] == "rate_limit")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(
                patina_store::limit_waits::resume_with_authority(
                    &fixture.pool,
                    fixture.scope(),
                    run,
                    "probe",
                    patina_contracts::v1::ResumeRunRequest::default(),
                    patina_store::limit_waits::Authority::Operator
                )
                .await?,
                patina_store::limit_waits::Resume::Accepted
            );
        }
        Ok(())
    })
    .await?;
    let elapsed = started.elapsed();
    let stored: (DateTime<Utc>, String) = sqlx::query_as(
        "SELECT lim.cooldown_until, lim.cooldown_reason FROM provider_credential_limit mapped
         JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
         WHERE mapped.subscription_account_id = $1",
    )
    .bind(account)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(stored.1, "provider_rate_limited");
    let attempts: i64 = query_scalar("SELECT count(*) FROM attempt WHERE run_id = $1")
        .bind(run.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(attempts, 2);
    if automatic {
        assert!(elapsed >= Duration::from_secs(5));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_subscription_success(&fixture, run, row, (2, 1)).await?;
    } else {
        assert!(stored.0 > Utc::now() + chrono::Duration::seconds(5));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_subscription_success(&fixture, run, row, (2, 1)).await?;
    }
    Ok(())
}

#[tokio::test]
async fn retry_after_seconds_waits_and_succeeds_on_the_same_run() -> TestResult {
    // The wait outlasts the execution limit, so success shows it is not charged as
    // execution time; the limit still leaves room for both attempts under CI load.
    retry_after_run("5".into(), 4_000, true).await
}

#[tokio::test]
async fn retry_after_http_date_allows_an_explicit_retry_before_reset() -> TestResult {
    let reset = Utc::now() + chrono::Duration::seconds(60);
    retry_after_run(
        reset.format("%a, %d %b %Y %H:%M:%S GMT").to_string(),
        8_000,
        false,
    )
    .await
}

#[tokio::test]
async fn refresh_clears_the_window_cooldown_and_preserves_a_concurrent_429() -> TestResult {
    let (fixture, _, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let reset = Utc::now() + chrono::Duration::hours(1);
    let retry_after = Utc::now() + chrono::Duration::minutes(30);
    let mut shared_scope = None;
    for allowed in [false, true] {
        query("UPDATE subscription_account SET refresh_requested_at = now() WHERE id = $1")
            .bind(id)
            .execute(&fixture.pool)
            .await?;
        let Some(SubscriptionChore::Refresh(lease, stored)) =
            claim_subscription_chore(&fixture.pool, Some(id)).await?
        else {
            return Err("keeper refresh lease expected".into());
        };
        let limits = json!({
            "ordinaryUsageAllowed": allowed,
            "primary": {"usedPercent": if allowed { 20 } else { 100 }, "resetsAt": reset.to_rfc3339()},
            "secondary": {"usedPercent": 20, "resetsAt": (reset + chrono::Duration::days(6)).to_rfc3339()},
        });
        let refresh = record_subscription_refresh(
            &fixture.pool,
            &lease,
            SignInUpdate {
                sealed_auth: &stored.sealed_auth,
                expires_at: reset,
                account_id: "test-account",
                plan_type: None,
            },
            SubscriptionMetadata {
                rate_limits: Some(&limits),
                models: None,
            },
        );
        if allowed {
            let shared: Uuid = query_scalar(
                "INSERT INTO provider_limit_scope (max_concurrent) VALUES (1) RETURNING id",
            )
            .fetch_one(&fixture.pool)
            .await?;
            query("UPDATE provider_credential_limit SET shared_scope_id = $2 WHERE subscription_account_id = $1")
                .bind(id).bind(shared).execute(&fixture.pool).await?;
            shared_scope = Some(shared);
            let record_429 = query(
                "UPDATE provider_limit_scope AS lim SET cooldown_until = $2,
                   cooldown_reason = 'provider_rate_limited' FROM provider_credential_limit mapped
                 WHERE lim.id IN (mapped.scope_id, mapped.shared_scope_id)
                   AND mapped.subscription_account_id = $1",
            )
            .bind(id)
            .bind(retry_after)
            .execute(&fixture.pool);
            let (refreshed, limited) = tokio::join!(refresh, record_429);
            refreshed?;
            assert_eq!(limited?.rows_affected(), 2);
        } else {
            refresh.await?;
        }
        let cooldown: (Option<DateTime<Utc>>, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT lim.subscription_window_until, lim.cooldown_until
             FROM provider_credential_limit mapped JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
             WHERE mapped.subscription_account_id = $1",
        ).bind(id).fetch_one(&fixture.pool).await?;
        assert_eq!(
            (
                cooldown.0.map(|t| t.timestamp()),
                cooldown.1.map(|t| t.timestamp())
            ),
            if allowed {
                (None, Some(retry_after.timestamp()))
            } else {
                (Some(reset.timestamp()), None)
            }
        );
    }
    let shared: (Option<DateTime<Utc>>, DateTime<Utc>) = sqlx::query_as(
        "SELECT subscription_window_until, cooldown_until FROM provider_limit_scope WHERE id = $1",
    )
    .bind(shared_scope)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(shared.0, None);
    assert_eq!(shared.1.timestamp(), retry_after.timestamp());
    Ok(())
}

#[tokio::test]
async fn openai_429_reaches_the_worker_before_the_provider_can_retry() -> TestResult {
    use oi_kit_providers::api_client::{ApiClient, AuthMethod};
    use patina_providers::OpenAiRunProvider;

    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let server_calls = Arc::clone(&calls);
    let backend = Server::start(move |request, _| {
        assert_eq!(request.uri().path(), "/v1/responses");
        if server_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .header("Retry-After", "1")
                .body(Full::new(Bytes::from_static(
                    br#"{"error":{"message":"fixture"}}"#,
                )))
                .unwrap()
        } else {
            success_response()
        }
    })
    .await;
    let client = ApiClient::with_timeout_and_tls(
        backend.base.clone(),
        AuthMethod::BearerToken("fixture".into()),
        Duration::from_secs(2),
        None,
    )?;
    let provider = OpenAiRunProvider::new(client);
    let worker = fixture.worker();
    worker
        .supervise(&claim, &CancellationToken::new(), |agent| async move {
            agent
                .execute(crate::agent::ModelSource::ApiKey(&provider))
                .await
        })
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.events(run).await?.last().unwrap().2["limit"]["reason"],
        "rate_limit"
    );
    let stored: String = query_scalar(
        "SELECT lim.cooldown_reason FROM provider_credential_limit mapped
         JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
         JOIN attempt a ON a.provider_key_id = mapped.provider_key_id
         WHERE a.run_id = $1",
    )
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(stored, "provider_rate_limited");
    Ok(())
}

#[tokio::test]
async fn missing_subscription_key_leaves_subscription_run_queued() -> TestResult {
    let (fixture, _, _) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let run = fixture.enqueue(10_000).await?;
    let worker = fixture.registration(true).await?;
    assert!(
        claim_run(&fixture.pool, &worker, Some(fixture.app), LEASE, QUEUE)
            .await?
            .is_none()
    );
    assert_eq!(fixture.snapshot(run).await?.status, "queued");
    Ok(())
}

#[tokio::test]
async fn admission_rechecks_the_application_subscription_permission() -> TestResult {
    let fixture = Fixture::new(Some("chatgpt:")).await?;
    let session = fixture.session().await?;
    query("UPDATE application SET allow_subscription = false WHERE id = $1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    assert!(matches!(
        fixture.submit(session, 10_000).await?,
        AcceptRunOutcome::PolicyRefused(patina_store::PolicyRefusal::SubscriptionNotAllowed),
    ));
    Ok(())
}

#[tokio::test]
async fn only_one_keeper_claims_an_account_and_a_stale_lease_cannot_release_it() -> TestResult {
    let (fixture, _, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let (first, second) = tokio::join!(
        claim_subscription_chore(&fixture.pool, Some(id)),
        claim_subscription_chore(&fixture.pool, Some(id)),
    );
    let ((Some(SubscriptionChore::Refresh(lease, _)), None)
    | (None, Some(SubscriptionChore::Refresh(lease, _)))) = (first?, second?)
    else {
        panic!("expected exactly one keeper lease");
    };
    query("UPDATE subscription_account SET keeper_until = clock_timestamp() - interval '1 second' WHERE id = $1")
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    let Some(SubscriptionChore::Refresh(replacement, _)) =
        claim_subscription_chore(&fixture.pool, Some(id)).await?
    else {
        panic!("expired lease was not reclaimable");
    };
    release_subscription_chore(&fixture.pool, &lease).await?;
    let held: Uuid = query_scalar("SELECT keeper_lease FROM subscription_account WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(held, replacement.token);
    release_subscription_chore(&fixture.pool, &replacement).await?;
    Ok(())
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

#[tokio::test]
async fn keeper_refresh_unblocks_run_and_preserves_rotated_token_and_unknown_fields() -> TestResult
{
    let (fixture, key, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let access = jwt(Utc::now() + chrono::Duration::hours(1));
    let expected = access.clone();
    let backend = Server::start(move |request, _| {
        if request.headers().get("authorization").is_none_or(|header| {
            header.as_bytes() != format!("Bearer {expected}").as_bytes()
        }) {
            return response(StatusCode::UNAUTHORIZED, "application/json", "{}");
        }
        match request.uri().path() {
            "/responses" => success_response(),
            "/models" => response(
                StatusCode::OK,
                "application/json",
                r#"{"models":[{"slug":"gpt-5.5","display_name":"GPT-5.5","visibility":"list","supported_reasoning_levels":[{"effort":"high"}]}]}"#,
            ),
            "/wham/usage" => response(
                StatusCode::OK,
                "application/json",
                r#"{"plan_type":"pro","rate_limit":{"allowed":true,"primary_window":{"used_percent":14,"limit_window_seconds":18000,"reset_at":1893456000}}}"#,
            ),
            _ => response(StatusCode::NOT_FOUND, "application/json", "{}"),
        }
    })
    .await;
    let issuer = Server::start(move |request, body| {
        if request.uri().path() != "/oauth/token"
            || !String::from_utf8_lossy(&body).contains("refresh_token=original-refresh")
        {
            return response(StatusCode::BAD_REQUEST, "text/plain", "unexpected request");
        }
        response(
            StatusCode::OK,
            "application/json",
            json!({
                "access_token": access,
                "refresh_token": "rotated-refresh",
                "expires_in": 3600,
            })
            .to_string(),
        )
    })
    .await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    );
    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(Arc::clone(&key), backends(backend.client()));
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        wait_for_refresh_request(&fixture, id).await?;
        keeper.tick(Some(id), &CancellationToken::new()).await?;
        Ok(())
    }))
    .await?;
    assert_subscription_success(&fixture, run, row, (2, 1)).await?;
    let (sealed, account, renewed): (Vec<u8>, String, bool) = sqlx::query_as(
        "SELECT sealed_auth, provider_account_id,
                access_expires_at > clock_timestamp() AND refreshed_at IS NOT NULL
                    AND models_refreshed_at IS NOT NULL AND refresh_requested_at IS NULL AND keeper_lease IS NULL
         FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(account, "test-account");
    assert!(renewed);
    let file: Value = serde_json::from_slice(&key.open(&fixture.profile.0, &sealed)?)?;
    let refresh_rotated = file["tokens"]["refresh_token"] == "rotated-refresh";
    let id_preserved = file["tokens"]["id_token"] == "original-id";
    assert!(refresh_rotated && id_preserved);
    assert_eq!(file["tokens"]["future_token_field"], json!(["keep me"]));
    assert_eq!(file["future_root_field"], json!({"keep": true}));
    assert_ne!(file["last_refresh"], "2026-01-01T00:00:00Z");
    let (plan, limits, models) = metadata(&fixture, id).await?;
    assert_eq!(plan.as_deref(), Some("pro"));
    assert_eq!(
        models,
        json!([{"id":"gpt-5.5","displayName":"GPT-5.5","efforts":["high"], "capabilities":{"thinkingSupported":true,"thinkingMode":"level","reasoningEfforts":["high"]}}])
    );
    DateTime::parse_from_rfc3339(limits["checkedAt"].as_str().unwrap())?;
    assert_eq!(
        limits,
        json!({
            "primary":{"usedPercent":14.0,"windowMinutes":300,"resetsAt":"2030-01-01T00:00:00.000Z"},
            "secondary":null,"ordinaryUsageAllowed":true,"checkedAt":limits["checkedAt"],
        })
    );
    Ok(())
}

async fn metadata(fixture: &Fixture, id: Uuid) -> TestResult<(Option<String>, Value, Value)> {
    Ok(sqlx::query_as(
        "SELECT plan_type, rate_limits, models FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?)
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

#[tokio::test]
async fn refresh_preserves_metadata_when_the_backend_cannot_read_it() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let limits = json!({"primary":null,"secondary":null,"ordinaryUsageAllowed":false,"checkedAt":"2026-01-01T00:00:00.000Z"});
    let models = json!([{"id":"previous","displayName":null,"efforts":[]}]);
    query("UPDATE subscription_account SET plan_type = 'plus', rate_limits = $2, models = $3, models_refreshed_at = '2020-01-01T00:00:00Z' WHERE id = $1")
        .bind(id)
        .bind(&limits)
        .bind(&models)
        .execute(&fixture.pool)
        .await?;
    let access = jwt(Utc::now() + chrono::Duration::hours(1));
    let (issuer, calls) = refresh_issuer(access).await;
    let backend =
        Server::start(|_, _| response(StatusCode::BAD_GATEWAY, "application/json", "{}")).await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        key,
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    );
    assert!(keeper.tick(Some(id), &CancellationToken::new()).await?);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        metadata(&fixture, id).await?,
        (Some("plus".to_owned()), limits, models)
    );
    let refreshed: bool = query_scalar(
        "SELECT access_expires_at > clock_timestamp() AND keeper_lease IS NULL AND models_refreshed_at = '2020-01-01T00:00:00Z'
         FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(refreshed);
    Ok(())
}

#[tokio::test]
async fn subscription_reloads_access_after_the_first_step_expires_it() -> TestResult {
    let expiry = Utc::now() + chrono::Duration::hours(1);
    let (fixture, key, id) = subscription(expiry).await?;
    let original = jwt(expiry);
    let replacement = jwt(expiry + chrono::Duration::hours(1));
    let (issuer, refreshes) = refresh_issuer(replacement.clone()).await;
    let pool = fixture.pool.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    let backend = Server::start_async(move |request, body| {
        let pool = pool.clone();
        let original = original.clone();
        let replacement = replacement.clone();
        let count = Arc::clone(&count);
        async move {
            if request.uri().path() != "/responses" {
                return response(StatusCode::NOT_FOUND, "application/json", "{}");
            }
            let authorization = &request.headers()["authorization"];
            match count.fetch_add(1, Ordering::Relaxed) {
                0 => {
                    assert_eq!(authorization.as_bytes(), format!("Bearer {original}").as_bytes());
                    query("UPDATE subscription_account SET access_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1")
                        .bind(id)
                        .execute(&pool)
                        .await
                        .unwrap();
                    response(
                        StatusCode::OK,
                        "text/event-stream",
                        "data: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"id\":\"resp_first\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-5.5\",\"output\":[{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"test_tool\",\"arguments\":\"{}\"}],\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"total_tokens\":3}}}\n\n",
                    )
                }
                1 => {
                    assert_eq!(authorization.as_bytes(), format!("Bearer {replacement}").as_bytes());
                    let request: Value = serde_json::from_slice(&body).unwrap();
                    assert!(request["input"].as_array().unwrap().iter().any(|item| {
                        item["type"] == "function_call_output" && item["call_id"] == "call_1"
                    }));
                    success_response()
                }
                _ => response(StatusCode::BAD_REQUEST, "application/json", "{}"),
            }
        }
    })
    .await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    );
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let run = fixture.enqueue(10_000).await?;
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        wait_for_refresh_request(&fixture, id).await?;
        assert!(keeper.tick(Some(id), &CancellationToken::new()).await?);
        Ok(())
    }))
    .await?;
    assert_subscription_success(&fixture, run, row, (4, 2)).await?;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(refreshes.load(Ordering::Relaxed), 1);
    Ok(())
}

async fn rejected_request(reject_retry: bool) -> TestResult {
    let expiry = Utc::now() + chrono::Duration::hours(1);
    let (fixture, key, id) = subscription(expiry).await?;
    let original = jwt(expiry);
    let replacement = jwt(expiry + chrono::Duration::hours(1));
    let (issuer, refreshes) = refresh_issuer(replacement.clone()).await;
    let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&attempts);
    let backend = Server::start(move |request, body| {
        if request.uri().path() != "/responses" {
            return response(StatusCode::NOT_FOUND, "application/json", "{}");
        }
        let authorization = &request.headers()["authorization"];
        let is_original = authorization.as_bytes() == format!("Bearer {original}").as_bytes();
        let is_replacement = authorization.as_bytes() == format!("Bearer {replacement}").as_bytes();
        assert!(is_original || is_replacement);
        captured.lock().unwrap().push((is_original, body));
        if is_original || reject_retry {
            response(StatusCode::UNAUTHORIZED, "application/json", "{}")
        } else {
            success_response()
        }
    })
    .await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    );
    let worker = fixture.worker();
    let run = fixture.enqueue(10_000).await?;
    let mut registration = fixture.registration(true).await?;
    registration.subscriptions_resolved = true;
    registration.heartbeat(&fixture.pool, 60_000).await?;
    let claimed = claim_run(
        &fixture.pool,
        &registration,
        Some(fixture.app),
        LEASE,
        QUEUE,
    )
    .await?
    .ok_or("subscription test run was not claimed")?;
    let catalog = super::tool_calls::catalog(false);
    let backend_client = backends(backend.client());
    let stop = CancellationToken::new();
    let source = SubscriptionSource {
        pool: &fixture.pool,
        key: &key,
        provider: SubscriptionProvider::Chatgpt,
        account: &fixture.profile.0,
        fence: claimed.fence,
        backends: &backend_client,
    };
    let tools = &catalog;
    let drive = worker.supervise(&claimed, &stop, |agent| async move {
        agent
            .execute_with_tools(ModelSource::Subscription(source), tools, &NoTools)
            .await
    });
    let refresh = async {
        wait_for_refresh_request(&fixture, id).await?;
        assert!(keeper.tick(Some(id), &CancellationToken::new()).await?);
        Ok::<_, Box<dyn Error>>(())
    };
    let ((), refresh_result) = tokio::join!(drive, refresh);
    refresh_result?;
    let row = fixture.snapshot(run).await?;
    if reject_retry {
        assert_eq!(row.status, "failed");
        assert_eq!(row.failure_code.as_deref(), Some("provider_auth_expired"));
        assert!(
            !fixture
                .events(run)
                .await?
                .iter()
                .any(|(_, kind, _)| kind == "text.delta")
        );
    } else {
        assert_subscription_success(&fixture, run, row, (2, 1)).await?;
    }
    let attempts = attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert!(attempts[0].0 && !attempts[1].0);
    assert_eq!(attempts[0].1, attempts[1].1);
    assert_advertised_catalog(&attempts[0].1, &catalog.provider_tools())?;
    assert_eq!(refreshes.load(Ordering::Relaxed), 1);
    Ok(())
}

fn assert_advertised_catalog(body: &[u8], expected: &[Tool]) -> TestResult {
    let request: Value = serde_json::from_slice(body)?;
    assert_eq!(request["prompt_cache_key"].as_str().unwrap().len(), 64);
    let advertised: Vec<_> = request["tools"]
        .as_array()
        .ok_or("missing provider tools")?
        .iter()
        .filter(|tool| tool["type"] == "function")
        .collect();
    assert_eq!(advertised.len(), expected.len());
    for (actual, expected) in advertised.iter().zip(expected) {
        assert_eq!(actual["name"].as_str(), Some(expected.name.as_ref()));
        assert_eq!(
            actual["description"].as_str(),
            expected.description.as_deref()
        );
        assert_eq!(
            actual["parameters"].as_object(),
            Some(expected.input_schema.as_ref())
        );
    }
    Ok(())
}

#[tokio::test]
async fn unauthorized_request_refreshes_and_retries_once() -> TestResult {
    Box::pin(rejected_request(false)).await
}

#[tokio::test]
async fn unauthorized_retry_fails_with_provider_auth_expired() -> TestResult {
    Box::pin(rejected_request(true)).await
}

#[tokio::test]
async fn forbidden_request_fails_at_deadline_without_a_new_token() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let attempts = Arc::new(AtomicUsize::new(0));
    let captured = Arc::clone(&attempts);
    let backend = Server::start(move |request, _| {
        assert_eq!(request.uri().path(), "/responses");
        captured.fetch_add(1, Ordering::Relaxed);
        response(StatusCode::FORBIDDEN, "application/json", "{}")
    })
    .await;
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let run = fixture.enqueue(5_000).await?;
    let row = run_subscription(
        &fixture,
        worker,
        run,
        wait_for_refresh_request(&fixture, id),
    )
    .await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("resource_exhausted"));
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
    Ok(())
}

async fn refuse_refresh(
    fixture: &Fixture,
    key: &Arc<SubscriptionKey>,
    backend: &Server,
    id: Uuid,
) -> TestResult {
    let issuer = Server::start(|_, _| {
        response(
            StatusCode::BAD_REQUEST,
            "application/json",
            r#"{"error":"invalid_grant"}"#,
        )
    })
    .await;
    SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    )
    .tick(Some(id), &CancellationToken::new())
    .await?;
    let state: (String, bool) = sqlx::query_as(
        "SELECT status, sealed_auth IS NULL AND keeper_lease IS NULL FROM subscription_account WHERE id = $1",
    ).bind(id).fetch_one(&fixture.pool).await?;
    assert_eq!(state, ("expired".to_owned(), true));
    Ok(())
}

#[tokio::test]
async fn refused_refresh_fails_the_run_waiting_for_it() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let backend = Server::backend("unused".to_owned()).await;
    let run = fixture.enqueue(10_000).await?;
    // Keep lease renewal from noticing the lost account before the waiting run does.
    let timing = Timing {
        lease_ms: 60_000,
        ..Fixture::timing(Duration::from_millis(150))
    };
    let worker = Worker::new(fixture.pool.clone(), timing, None)
        .with_subscription(Arc::clone(&key), backends(backend.client()));
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        wait_for_refresh_request(&fixture, id).await?;
        refuse_refresh(&fixture, &key, &backend, id).await
    }))
    .await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("provider_auth_expired"));
    assert!(row.input_tokens.is_none() && row.output_tokens.is_none());
    Ok(())
}

#[tokio::test]
async fn refused_refresh_fails_a_run_during_its_model_request() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let sent = Arc::new(Notify::new());
    let notify = Arc::clone(&sent);
    let backend = Server::start_async(move |_, _| {
        notify.notify_one();
        std::future::pending()
    })
    .await;
    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(Arc::clone(&key), backends(backend.client()));
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        sent.notified().await;
        query("UPDATE subscription_account SET refresh_requested_at=clock_timestamp() WHERE id=$1")
            .bind(id)
            .execute(&fixture.pool)
            .await?;
        refuse_refresh(&fixture, &key, &backend, id).await
    }))
    .await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("provider_auth_expired"));
    assert!(row.input_tokens.is_none() && row.output_tokens.is_none());
    Ok(())
}

#[tokio::test]
async fn a_requested_cancellation_wins_over_an_expired_sign_in() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let sent = Arc::new(Notify::new());
    let notify = Arc::clone(&sent);
    let backend = Server::start_async(move |_, _| {
        notify.notify_one();
        std::future::pending()
    })
    .await;
    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        sent.notified().await;
        query(
            "WITH expired AS (
                 UPDATE subscription_account SET status='expired',sealed_auth=NULL,access_expires_at=NULL
                 WHERE id=$1)
             UPDATE run SET cancel_requested_at=clock_timestamp() WHERE id=$2",
        )
        .bind(id)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
        Ok(())
    }))
    .await?;
    assert_eq!(row.status, "cancelled");
    assert_eq!(row.failure_code, None);
    Ok(())
}

async fn login_and_refresh_issuer(approval: Arc<AtomicBool>) -> Server {
    Server::start(move |request, body| {
        let (status, body) = match request.uri().path() {
            "/api/accounts/deviceauth/usercode" => (
                StatusCode::OK,
                json!({
                    "device_auth_id": "test-device-id",
                    "user_code": "TEST-CODE",
                    "interval": 1,
                }),
            ),
            "/api/accounts/deviceauth/token" if approval.load(Ordering::Acquire) => (
                StatusCode::OK,
                json!({
                    "authorization_code": "test-approval",
                    "code_verifier": "test-verifier",
                }),
            ),
            "/api/accounts/deviceauth/token" => (StatusCode::FORBIDDEN, json!({})),
            "/oauth/token" => (
                StatusCode::OK,
                json!({
                    "access_token": jwt(Utc::now() + chrono::Duration::hours(1)),
                    "refresh_token": if String::from_utf8_lossy(&body).contains("grant_type=refresh_token") {
                        "renewed-refresh"
                    } else {
                        "new-login-refresh"
                    },
                    "id_token": format!("e30.{}.fixture", URL_SAFE_NO_PAD.encode(
                        json!({"https://api.openai.com/auth": {"chatgpt_plan_type": "plus"}}).to_string()
                    )),
                    "expires_in": 3600,
                }),
            ),
            _ => (StatusCode::NOT_FOUND, json!({})),
        };
        response(status, "application/json", body.to_string())
    })
    .await
}

async fn keeper_pool_for_accounts(
    pool: &sqlx::PgPool,
    login: Uuid,
    refresh: Uuid,
) -> TestResult<sqlx::PgPool> {
    // The keeper scans system-wide, so expose only this test's accounts through its connections.
    Ok(sqlx::postgres::PgPoolOptions::new()
        .after_connect(move |connection, _| {
            Box::pin(async move {
                query(sqlx::AssertSqlSafe(format!(
                    "CREATE TEMP VIEW subscription_account AS SELECT * FROM public.subscription_account
                 WHERE id IN ('{login}', '{refresh}')",
                )))
                .execute(connection)
                .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await?)
}

#[tokio::test]
async fn keeper_refreshes_another_account_before_device_login_finishes() -> TestResult {
    let (fixture, key, refresh_id) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let login_name = format!("login-{}", Uuid::now_v7());
    let id: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider, provider_account_id, models, models_refreshed_at)
         VALUES ($1, 'chatgpt', 'previous-account', $2, now()) RETURNING id",
    )
    .bind(&login_name)
    .bind(json!([{"id":"previous","displayName":null,"efforts":[]}]))
    .fetch_one(&fixture.pool)
    .await?;
    let approved = Arc::new(AtomicBool::new(false));
    let issuer = login_and_refresh_issuer(Arc::clone(&approved)).await;
    let keeper = SubscriptionKeeper::new(
        keeper_pool_for_accounts(&fixture.pool, id, refresh_id).await?,
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        issuer.client(),
    );
    let stop = CancellationToken::new();
    let approve_when_published = async {
        loop {
            let published: (Option<String>, Option<String>, Option<bool>) = sqlx::query_as(
                "SELECT login_user_code, login_url, login_expires_at > clock_timestamp()
                 FROM subscription_account WHERE id = $1",
            )
            .bind(id)
            .fetch_one(&fixture.pool)
            .await
            .unwrap();
            if let (Some(code), Some(url), Some(true)) = published {
                assert_eq!(code, "TEST-CODE");
                assert_eq!(url, format!("{}/codex/device", issuer.base));
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        query("UPDATE subscription_account SET refresh_requested_at = now() WHERE id = $1")
            .bind(refresh_id)
            .execute(&fixture.pool)
            .await?;
        loop {
            let sealed: Vec<u8> =
                query_scalar("SELECT sealed_auth FROM subscription_account WHERE id = $1")
                    .bind(refresh_id)
                    .fetch_one(&fixture.pool)
                    .await?;
            let file: Value = serde_json::from_slice(&key.open(&fixture.profile.0, &sealed)?)?;
            if file["tokens"]["refresh_token"] == "renewed-refresh" {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        approved.store(true, Ordering::Release);
        while !query_scalar::<_, bool>(
            "SELECT status = 'active' FROM subscription_account WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?
        {
            sleep(Duration::from_millis(20)).await;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let ((), result) = tokio::join!(keeper.run(stop.clone()), async {
        let result = timeout(Duration::from_secs(20), approve_when_published).await;
        stop.cancel();
        result
    });
    result??;
    let sealed: Vec<u8> = query_scalar(
        "SELECT sealed_auth FROM subscription_account
         WHERE id = $1 AND status = 'active' AND provider_account_id = 'test-account'
           AND models = '[]'::jsonb AND models_refreshed_at IS NULL AND plan_type = 'plus'
           AND login_user_code IS NULL AND login_url IS NULL
           AND login_expires_at IS NULL AND keeper_lease IS NULL",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    let file: Value = serde_json::from_slice(&key.open(&login_name, &sealed)?)?;
    let saved_token = file["tokens"]["refresh_token"] == "new-login-refresh";
    assert!(saved_token);
    assert!(file["last_refresh"].is_string());
    Ok(())
}

async fn assert_antigravity_sign_in_was_refreshed(
    fixture: &Fixture,
    key: &SubscriptionKey,
    id: Uuid,
) -> TestResult {
    let (name, sealed_auth): (String, Vec<u8>) =
        query_as("SELECT name, sealed_auth FROM subscription_account WHERE id = $1")
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    let plaintext = key.open(&name, &sealed_auth)?;
    let sign_in: Value = serde_json::from_slice(&plaintext)?;
    assert_eq!(sign_in["access_token"], "fake-refreshed-access");
    assert_eq!(sign_in["refresh_token"], "fake-refresh");
    assert_eq!(
        sign_in["project_id"], "fake-project",
        "a refresh discovers the project sign-in fell back from"
    );
    assert_eq!(sign_in["email"], "fake-user@example.invalid");
    assert!(sign_in.get("project_unconfirmed").is_none());
    Ok(())
}

async fn assert_antigravity_catalog_carries_per_model_quota(
    fixture: &Fixture,
    id: Uuid,
) -> TestResult {
    let (models, limits): (Value, Option<Value>) =
        query_as("SELECT models, rate_limits FROM subscription_account WHERE id = $1")
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(
        models,
        json!([
            {
                "id": "claude-sonnet-4-6", "displayName": null, "efforts": [],
                "quota": {"remainingPercent": 0, "resetsAt": null},
            },
            {"id": "gemini-3-flash", "displayName": null, "efforts": [], "quota": null},
            {
                "id": "gemini-3-pro", "displayName": "Gemini 3 Pro", "efforts": [],
                "quota": {"remainingPercent": 62.5, "resetsAt": "2026-12-16T20:00:00.000Z"},
            },
        ])
    );
    assert_eq!(
        limits, None,
        "per-model quota must not put the whole account in cooldown"
    );
    Ok(())
}

#[tokio::test]
async fn antigravity_paste_login_retries_bad_callback_then_signs_in_and_refreshes() -> TestResult {
    // Cloud Code is down when the account signs in, so the project is only a fallback until
    // the first refresh discovers it.
    let fixture = Fixture::new(Some("antigravity:")).await?;
    let name = fixture.profile.0.clone();
    let id: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider) VALUES ($1, 'antigravity') RETURNING id",
    )
    .bind(&name)
    .fetch_one(&fixture.pool)
    .await?;
    let key = test_key()?;
    let exchanges = Arc::new(AtomicUsize::new(0));
    let server = Server::start({
        let exchanges = Arc::clone(&exchanges);
        move |request, body| antigravity_reply(request.uri().path(), &body, &exchanges)
    })
    .await;
    let auth = AntigravityAuth::with_test_endpoints(
        "fake-client-id".into(),
        "fake-client-secret".into(),
        &server.base,
        &[&server.base],
    )?;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&server.base)?,
        server.client(),
    )
    .with_antigravity_models(
        patina_providers::antigravity::AntigravityBackend::with_test_bases(&[&server.base])?,
    )
    .with_antigravity(Some(auth));
    let shutdown = CancellationToken::new();
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let (url, sealed): (String, Vec<u8>) =
        query_as("SELECT login_url, login_sealed_pending FROM subscription_account WHERE id = $1")
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    let state = url::Url::parse(&url)?
        .query_pairs()
        .find(|(key, _)| key == "state")
        .ok_or("missing OAuth state")?
        .1
        .into_owned();
    assert!(
        !sealed
            .windows(state.len())
            .any(|bytes| bytes == state.as_bytes())
    );
    assert_eq!(
        submit_login_callback(&fixture.pool, &name, "code=fake-code&state=wrong-state").await?,
        SubmitLoginCallback::Accepted,
    );
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let still_open: bool = query_scalar(
        "SELECT status = 'awaiting_login' AND login_url = $2 AND login_callback IS NULL
            AND login_expires_at > clock_timestamp() FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .bind(&url)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(still_open);
    assert_eq!(exchanges.load(std::sync::atomic::Ordering::Relaxed), 0);

    let callback = format!("http://localhost:51121/oauth-callback?code=fake-code&state={state}");
    assert_eq!(
        submit_login_callback(&fixture.pool, &name, &callback).await?,
        SubmitLoginCallback::Accepted
    );
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let cleared: bool = query_scalar(
        "SELECT status = 'active' AND provider_account_id <> 'fake-project'
            AND login_kind IS NULL AND login_url IS NULL AND login_user_code IS NULL
            AND login_callback IS NULL AND login_sealed_pending IS NULL AND login_expires_at IS NULL
         FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(cleared);
    assert!(keeper.tick(Some(id), &shutdown).await?);
    assert_antigravity_sign_in_was_refreshed(&fixture, &key, id).await?;
    assert_eq!(exchanges.load(std::sync::atomic::Ordering::Relaxed), 2);
    assert_antigravity_catalog_carries_per_model_quota(&fixture, id).await?;

    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, mock_backends(&server));
    let row = run_subscription(&fixture, worker, run, async { Ok(()) }).await?;
    assert_subscription_success(&fixture, run, row, (2, 1)).await
}

fn antigravity_reply(path: &str, body: &[u8], exchanges: &AtomicUsize) -> Response<Full<Bytes>> {
    let json = match path {
        "/token" => {
            exchanges.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut form = url::Url::parse("https://example.invalid").unwrap();
            form.set_query(Some(std::str::from_utf8(body).unwrap()));
            let fields: std::collections::HashMap<_, _> = form.query_pairs().into_owned().collect();
            match fields["grant_type"].as_str() {
                "authorization_code" => {
                    assert_eq!(fields["code"], "fake-code");
                    assert_eq!(fields["code_verifier"].len(), 43);
                    json!({"access_token":"fake-access", "refresh_token":"fake-refresh", "expires_in":3600})
                }
                "refresh_token" => {
                    assert_eq!(fields["refresh_token"], "fake-refresh");
                    json!({"access_token":"fake-refreshed-access", "expires_in":3600})
                }
                _ => panic!("unexpected grant"),
            }
        }
        "/oauth2/v1/userinfo" => json!({"email":"fake-user@example.invalid"}),
        "/v1internal:loadCodeAssist"
            if exchanges.load(std::sync::atomic::Ordering::Relaxed) < 2 =>
        {
            return response(StatusCode::SERVICE_UNAVAILABLE, "application/json", "{}");
        }
        "/v1internal:loadCodeAssist" => json!({"projectId":"fake-project"}),
        "/v1internal:fetchAvailableModels" => json!({"models": {
            "gemini-3-pro": {
                "displayName": "Gemini 3 Pro",
                "quotaInfo": {"remainingFraction": 0.625, "resetTime": "2026-12-16T20:00:00Z"},
            },
            "claude-sonnet-4-6": {"quotaInfo": {"remainingFraction": -0.2}},
            "gemini-3-flash": {"quotaInfo": {"resetTime": "2026-12-16T20:00:00Z"}},
        }}),
        "/v1internal:streamGenerateContent" => return antigravity_stream(),
        _ => panic!("unexpected request {path}"),
    };
    response(StatusCode::OK, "application/json", json.to_string())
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

#[tokio::test]
async fn claude_paste_login_signs_in_refreshes_and_runs_as_claude_code() -> TestResult {
    let fixture = Fixture::new(Some("claude:")).await?;
    let name = fixture.profile.0.clone();
    let id: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider) VALUES ($1, 'claude') RETURNING id",
    )
    .bind(&name)
    .fetch_one(&fixture.pool)
    .await?;
    let key = test_key()?;
    let server = Server::start(|request, body| claude_reply(request.uri().path(), &body)).await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&server.base)?,
        server.client(),
    )
    .with_claude_models(patina_providers::claude::ClaudeBackend::with_test_base(
        &server.base,
    )?)
    .with_claude(ClaudeAuth::with_test_endpoints(&server.base)?);
    let shutdown = CancellationToken::new();
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let url: String = query_scalar("SELECT login_url FROM subscription_account WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?;
    let state = url::Url::parse(&url)?
        .query_pairs()
        .find(|(key, _)| key == "state")
        .ok_or("missing OAuth state")?
        .1
        .into_owned();

    assert_eq!(
        submit_login_callback(&fixture.pool, &name, &format!("fake-code#{state}")).await?,
        SubmitLoginCallback::Accepted
    );
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let active: bool = query_scalar(
        "SELECT status = 'active' AND provider_account_id = 'fake-account'
            AND login_kind IS NULL AND login_callback IS NULL
         FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(active);
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let sealed_auth: Vec<u8> =
        query_scalar("SELECT sealed_auth FROM subscription_account WHERE id = $1")
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    let sign_in: Value = serde_json::from_slice(&key.open(&name, &sealed_auth)?)?;
    assert_eq!(sign_in["access_token"], "fake-refreshed-access");
    assert_eq!(sign_in["refresh_token"], "fake-rotated-refresh");
    assert_eq!(sign_in["email"], "fake-user@example.invalid");
    let models: Value = query_scalar("SELECT models FROM subscription_account WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(
        models,
        json!([{"id": "claude-fixture-4", "displayName": "Claude Fixture 4", "efforts": [], "quota": null}])
    );
    let limits: Value = query_scalar("SELECT rate_limits FROM subscription_account WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(
        limits["primary"],
        json!({"usedPercent": 12.5, "windowMinutes": 300, "resetsAt": "2026-12-16T20:00:00.000Z"})
    );
    assert_eq!(
        limits["secondary"],
        json!({"usedPercent": 41.5, "windowMinutes": 10080, "resetsAt": "2026-12-20T08:30:00.000Z"})
    );
    assert!(limits["checkedAt"].is_string());

    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, mock_backends(&server));
    let row = run_subscription(&fixture, worker, run, async { Ok(()) }).await?;
    assert_subscription_success(&fixture, run, row, (2, 1)).await
}

fn claude_reply(path: &str, body: &[u8]) -> Response<Full<Bytes>> {
    if path == "/api/oauth/usage" {
        return response(
            StatusCode::OK,
            "application/json",
            json!({
                "five_hour": {"utilization": 12.5, "resets_at": "2026-12-16T20:00:00.000000+00:00"},
                "seven_day": {"utilization": 41.5, "resets_at": "2026-12-20T08:30:00+00:00"},
                "seven_day_opus": null,
            })
            .to_string(),
        );
    }
    if path == "/v1/models" {
        return response(
            StatusCode::OK,
            "application/json",
            json!({"data": [
                {"type": "model", "id": "claude-fixture-4", "display_name": "Claude Fixture 4"},
                {"type": "model", "id": "claude-image-1", "display_name": "Image"},
            ]})
            .to_string(),
        );
    }
    let request: Value = serde_json::from_slice(body).unwrap();
    let json = match path {
        "/v1/oauth/token" => match request["grant_type"].as_str() {
            Some("authorization_code") => {
                assert_eq!(request["code"], "fake-code");
                json!({
                    "access_token": "fake-access",
                    "refresh_token": "fake-refresh",
                    "expires_in": 3600,
                    "account": {"uuid": "fake-account", "email_address": "fake-user@example.invalid"},
                })
            }
            Some("refresh_token") => {
                assert_eq!(request["refresh_token"], "fake-refresh");
                json!({
                    "access_token": "fake-refreshed-access",
                    "refresh_token": "fake-rotated-refresh",
                    "expires_in": 3600,
                })
            }
            _ => panic!("unexpected grant"),
        },
        "/v1/messages" => {
            assert_eq!(
                request["messages"][0]["content"][0]["cache_control"]["ttl"],
                "1h"
            );
            assert!(
                request["system"][0]["text"]
                    .as_str()
                    .unwrap()
                    .starts_with("x-anthropic-billing-header:")
            );
            return claude_stream();
        }
        _ => panic!("unexpected request {path}"),
    };
    response(StatusCode::OK, "application/json", json.to_string())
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

#[tokio::test]
async fn subscription_reloads_rotated_credentials_after_siblings_are_claimed() -> TestResult {
    let expiry = Utc::now() + chrono::Duration::hours(1);
    let (f, key, account) = subscription(expiry).await?;
    query("UPDATE application SET max_active_workflow_runs=2,max_active_runs_per_tenant=2,max_web_search='off' WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    query("UPDATE provider_limit_scope SET max_concurrent=2 WHERE id IN (SELECT scope_id FROM provider_credential_limit WHERE subscription_account_id=$1)")
        .bind(account).execute(&f.pool).await?;
    let branch = |id: &str| {
        json!({"kind":"agent","id":id,"agent":{"type":"inline","definition":{
        "formatVersion":1,"profile":{"id":f.profile,"revision":1}}},"prompt":["Read"]})
    };
    super::workflows::submit(&f,json!({"definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
        "root":{"kind":"parallel","id":"both","branches":[branch("first"),branch("second")]}}}})).await?;
    super::workflows::tick(&f, 1).await?;
    let mut registration = f.registration(false).await?;
    registration.subscriptions_resolved = true;
    registration.slots = 2;
    registration.heartbeat(&f.pool, 60000).await?;
    let claim = || claim_run(&f.pool, &registration, Some(f.app), 60000, QUEUE);
    let first = claim().await?.ok_or("first sibling")?;
    let second = claim().await?.ok_or("second sibling")?;
    let replacement = jwt(expiry + chrono::Duration::hours(1));
    let (issuer, _) = refresh_issuer(replacement.clone()).await;
    let server = Server::backend(replacement).await;
    let keeper = SubscriptionKeeper::new(
        f.pool.clone(),
        key.clone(),
        ChatGptAuth::with_issuer(&issuer.base)?,
        server.client(),
    );
    let clients = backends(server.client());
    let worker = f.worker();
    let stop = CancellationToken::new();
    let drive = async |run: &ClaimedRun| {
        let source = SubscriptionSource {
            pool: &f.pool,
            key: &key,
            provider: SubscriptionProvider::Chatgpt,
            account: &f.profile.0,
            fence: run.fence,
            backends: &clients,
        };
        worker
            .supervise(run, &stop, |agent| async move {
                agent.execute(ModelSource::Subscription(source)).await
            })
            .await;
    };
    query("UPDATE subscription_account SET access_expires_at=now()-interval '1 second',refresh_requested_at=now() WHERE id=$1")
            .bind(account).execute(&f.pool).await?;
    assert!(keeper.tick(Some(account), &stop).await?);
    drive(&first).await;
    drive(&second).await;
    for run in [first, second] {
        assert_eq!(f.snapshot(run.fence.run_id).await?.status, "succeeded");
        assert_eq!(
            query_scalar::<_, i64>(
                "SELECT count(*) FROM operator_model_call WHERE application_id=$1 AND run_id=$2"
            )
            .bind(f.app.0)
            .bind(run.fence.run_id.0)
            .fetch_one(&f.pool)
            .await?,
            1
        );
    }
    Ok(())
}
