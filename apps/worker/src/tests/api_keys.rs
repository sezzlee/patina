use std::sync::atomic::AtomicUsize;

use http_body_util::Full;
use hyper::{Response, StatusCode, body::Bytes};
use patina_providers::provider_key::{ProviderKey, ProviderKeySealer};
use patina_store::provider_key_check::ClaimedKeyCheck;

use super::{
    subscription::{Server, claude_stream, run_subscription},
    *,
};

const KEY: &str = "fixture-key-123456789";

mod long_box;

#[tokio::test]
async fn session_models_survive_refresh_and_reclaim_but_new_sessions_see_new_limits() -> TestResult
{
    use patina_contracts::v1::ReasoningEffort;
    use patina_store::execution::{recover_expired_runs, release_for_recovery};

    let f = Fixture::new(None).await?;
    query("UPDATE profile_revision SET allowed_models=ARRAY['alternate'], settings=settings || $2 WHERE profile_id=$1")
        .bind(&f.profile.0).bind(json!({"allowedReasoningEfforts":["high"],"callModels":["scripted","alternate"]}))
        .execute(&f.pool).await?;
    let models = |limit, efforts: Vec<&str>| {
        json!([
            {"id":"scripted", "displayName":null, "efforts":[], "capabilities":{"contextWindow":limit}},
            {"id":"alternate", "displayName":null, "efforts":efforts, "capabilities":{"contextWindow":limit+1, "maxOutputTokens":64,"thinkingSupported":true,"thinkingMode":"adaptive"}}
        ])
    };
    let refresh = "UPDATE provider_key SET provider='anthropic', models=$2 WHERE name=$1";
    query(refresh)
        .bind(&f.profile.0)
        .bind(models(300_000, vec!["high"]))
        .execute(&f.pool)
        .await?;
    let old = f.session().await?;
    query(refresh)
        .bind(&f.profile.0)
        .bind(models(200_000, vec!["low"]))
        .execute(&f.pool)
        .await?;
    let new = f.session().await?;
    let input = json!({"kind":"text","text":"hi"});
    let mut request = f.admission(new, &input);
    request.model = Some("alternate");
    request.options.reasoning_effort = Some(ReasoningEffort::High);
    assert!(matches!(
        accept_run(&f.pool, &request).await?,
        AcceptRunOutcome::UnsupportedFeature(patina_store::UnsupportedFeature::ReasoningEffort)
    ));
    request.session_id = old;
    assert!(matches!(
        accept_run(&f.pool, &request).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let claim = f.claim().await?;
    let caps = claim.pinned.unwrap().capabilities;
    assert_eq!(
        (caps.context_window, caps.max_output_tokens),
        (Some(300_001), Some(64))
    );
    release_for_recovery(&f.pool, claim.fence).await?;
    assert_eq!(recover_expired_runs(&f.pool, Some(f.app)).await?, 1);
    assert_eq!(f.claim().await?.pinned.unwrap().capabilities, caps);
    let snapshot: Value =
        query_scalar("SELECT model_capabilities FROM session WHERE application_id=$1 AND id=$2")
            .bind(f.app.0)
            .bind(new.0)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(snapshot["scripted"]["contextWindow"], 200_000);
    assert_eq!(snapshot["alternate"]["contextWindow"], 200_001);
    Ok(())
}

#[tokio::test]
async fn legacy_session_keeps_unpinned_model_behavior() -> TestResult {
    let f = Fixture::new(None).await?;
    f.neutral(json!({"effort":"high"})).await?;
    query("UPDATE provider_key SET provider='anthropic',models=$2 WHERE name=$1")
        .bind(&f.profile.0)
        .bind(json!([{"id":"scripted","displayName":null,"efforts":[],
            "capabilities":{"reasoningEfforts":["low"]}}]))
        .execute(&f.pool)
        .await?;
    let session = f.session().await?;
    assert!(matches!(
        f.submit(session, 60_000).await?,
        AcceptRunOutcome::UnsupportedFeature(patina_store::UnsupportedFeature::ReasoningEffort)
    ));
    query("UPDATE session SET model_capabilities=NULL WHERE application_id=$1 AND id=$2")
        .bind(f.app.0)
        .bind(session.0)
        .execute(&f.pool)
        .await?;
    assert!(matches!(
        f.submit(session, 60_000).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    assert!(f.claim().await?.pinned.is_none());
    Ok(())
}

#[tokio::test]
async fn api_key_worker_streams_anthropic_and_gemini_with_catalog_cost_and_key_cooldown()
-> TestResult {
    let sealer = ProviderKeySealer::parse(
        "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=",
    )?;

    for (provider, model) in [
        ("anthropic", "claude-sonnet-4-6"),
        ("gemini", "gemini-2.5-flash"),
    ] {
        let fixture = Fixture::new(None).await?;
        let name = &fixture.profile.0;
        let key_id: uuid::Uuid = query_scalar(
            "UPDATE provider_key SET provider = $2, sealed_secret = $3 WHERE name = $1 RETURNING id",
        )
        .bind(name).bind(provider).bind(sealer.seal(name, KEY)?)
        .fetch_one(&fixture.pool).await?;
        let mut settings = json!({
            "model": model,
            "toolPolicy": {"gateway": {"mode": "all"}, "webSearch": {"mode":"live"}}
        });
        if provider == "gemini" {
            settings["toolPolicy"]["webSearch"]["domains"] = json!(["example.com"]);
        }
        query("UPDATE profile_revision SET settings = $2 WHERE profile_id = $1")
            .bind(name)
            .bind(settings)
            .execute(&fixture.pool)
            .await?;
        let run = fixture.enqueue(60_000).await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let server = Server::start(move |request, body| {
            for hidden in [
                "root-ledger-v2",
                "executionPolicyVersion",
                "experimentVariantId",
            ] {
                assert!(
                    !body
                        .windows(hidden.len())
                        .any(|bytes| bytes == hidden.as_bytes())
                );
            }
            let body: Value = serde_json::from_slice(&body).unwrap();
            let attempt = handler_calls.fetch_add(1, Ordering::SeqCst);
            if provider == "anthropic" {
                assert_eq!(request.uri().path(), "/v1/messages");
                assert_eq!(request.headers()["x-api-key"], KEY);
                assert!(
                    body["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|tool| tool["type"] == "web_search_20250305")
                );
            } else {
                assert_eq!(
                    request.uri().path(),
                    "/v1beta/models/gemini-2.5-flash:streamGenerateContent"
                );
                assert_eq!(request.headers()["x-goog-api-key"], KEY);
                // A domain allowlist cannot be enforced by Gemini native search.
                assert!(body["tools"].get("googleSearch").is_none());
                let functions = body["tools"]["functionDeclarations"].as_array().unwrap();
                assert!(functions.iter().any(|tool| tool["name"] == "web_fetch"));
            }
            if attempt == 0 {
                Response::builder()
                    .status(StatusCode::TOO_MANY_REQUESTS)
                    .header("retry-after", "1")
                    .body(Full::new(Bytes::from_static(b"{}")))
                    .unwrap()
            } else if provider == "anthropic" {
                claude_stream()
            } else {
                gemini_stream()
            }
        })
        .await;
        let worker = local_worker(&fixture, &server)?;
        let row = run_subscription(&fixture, worker, run, std::future::ready(Ok(()))).await?;
        assert_eq!(row.status, "succeeded");
        assert_eq!(row.result, Some(json!({"kind":"text","text":"Hello"})));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let (stored_provider, priced): (String, bool) = query_as(
            "SELECT provider, COALESCE(cost_usd > 0, false) FROM operator_model_call
             WHERE run_id = $1 AND credential_id = $2 AND output_tokens > 0",
        )
        .bind(run.0)
        .bind(key_id)
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!(stored_provider, provider);
        verify_retry_prefix(&fixture, run).await?;
        assert!(
            priced,
            "catalog should price the {provider} call with reported usage"
        );
        check_key_cooldown(&fixture, key_id).await?;
    }
    Ok(())
}

async fn check_key_cooldown(fixture: &Fixture, key_id: uuid::Uuid) -> TestResult {
    let cooldown: bool = query_scalar(
            "SELECT scope.cooldown_until IS NOT NULL AND scope.cooldown_reason = 'provider_rate_limited'
             FROM provider_credential_limit mapped
             JOIN provider_limit_scope scope ON scope.id = mapped.scope_id
             WHERE mapped.provider_key_id = $1",
        ).bind(key_id).fetch_one(&fixture.pool).await?;
    assert!(cooldown);
    Ok(())
}

fn gemini_stream() -> Response<Full<Bytes>> {
    let response = json!({
        "candidates": [{"content":{"role":"model","parts":[{"text":"Hello"}]},
            "finishReason":"STOP"}],
        "usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":1,
            "cachedContentTokenCount":0,"totalTokenCount":3}
    });
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(Full::new(Bytes::from(format!("data: {response}\n\n"))))
        .unwrap()
}

async fn local_key(provider: &str, model: &str, server: &Server) -> TestResult<(Fixture, Worker)> {
    let f = Fixture::new(None).await?;
    query("UPDATE provider_key SET provider=$2 WHERE name=$1")
        .bind(&f.profile.0)
        .bind(provider)
        .execute(&f.pool)
        .await?;
    query("UPDATE profile_revision SET settings=jsonb_build_object('model',$2::text) WHERE profile_id=$1")
        .bind(&f.profile.0).bind(model).execute(&f.pool).await?;
    let worker = local_worker(&f, server)?;
    Ok((f, worker))
}

fn local_worker(f: &Fixture, server: &Server) -> TestResult<Worker> {
    let key = ProviderKey::parse(
        "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT",
    )?;
    Ok(f.worker_with_key(Some(key))
        .with_api_key_test_host(server.base.clone()))
}

#[tokio::test]
async fn a_key_the_provider_refuses_during_a_run_is_queued_for_a_check_without_changing_the_failure()
-> TestResult {
    let server = Server::start(|_, _| {
        super::subscription::response(
            StatusCode::UNAUTHORIZED,
            "application/json",
            r#"{"type":"error","error":{"type":"authentication_error","message":"private"}}"#,
        )
    })
    .await;
    let (f, worker) = local_key("anthropic", "claude-sonnet-4-6", &server).await?;
    let session = f.session().await?;
    let AcceptRunOutcome::Accepted(run) = f.submit(session, 60000).await? else {
        return Err("missing run".into());
    };

    let row = run_subscription(&f, worker, run.run.id, async { Ok(()) }).await?;

    assert_eq!(row.failure_code.as_deref(), Some("provider_auth_expired"));
    let requested: bool =
        query_scalar("SELECT check_requested_at IS NOT NULL FROM provider_key WHERE name = $1")
            .bind(&f.profile.0)
            .fetch_one(&f.pool)
            .await?;
    assert!(requested);
    Ok(())
}

#[tokio::test]
async fn the_key_keeper_records_what_the_provider_answers() -> TestResult {
    for (status, body, rejected, model) in [
        (
            StatusCode::OK,
            r#"{"data":[{"id":"gpt-5.4"},{"id":"text-embedding-3"}]}"#,
            false,
            Some("gpt-5.4"),
        ),
        (StatusCode::UNAUTHORIZED, "{}", true, None),
    ] {
        let server = Server::start(move |_, _| {
            super::subscription::response(status, "application/json", body)
        })
        .await;
        let f = Fixture::new(None).await?;
        let key = ProviderKey::parse(
            "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT",
        )?;
        let verifier = patina_providers::key_check::ProviderKeyVerifier::new(
            format!("{}/v1", server.base).parse()?,
        )?;
        let keeper = patina_worker::ProviderKeyKeeper::new(f.pool.clone(), key, verifier);
        let token = uuid::Uuid::new_v4();
        let sealer = ProviderKeySealer::parse(
            "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=",
        )?;
        let claimed: ClaimedKeyCheck = query_as(
            "UPDATE provider_key SET keeper_lease = $2, keeper_until = now() + interval '1 minute',
                    sealed_secret = $3
             WHERE name = $1
             RETURNING id, name, provider, base_url, sealed_secret, key_id, keeper_lease AS token",
        )
        .bind(&f.profile.0)
        .bind(token)
        .bind(sealer.seal(&f.profile.0, "fixture-key-0123456789abcdef")?)
        .fetch_one(&f.pool)
        .await?;
        let name = claimed.name.clone();

        keeper.check(claimed).await?;

        let (is_rejected, models): (bool, Value) =
            query_as("SELECT rejected_at IS NOT NULL, models FROM provider_key WHERE name = $1")
                .bind(&name)
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(is_rejected, rejected);
        let ids: Vec<&str> = models.as_array().map_or_else(Vec::new, |models| {
            models
                .iter()
                .filter_map(|model| model["id"].as_str())
                .collect()
        });
        assert_eq!(ids.first().copied(), model);
    }
    Ok(())
}

#[tokio::test]
async fn gemini_requires_stop_and_never_dispatches_partial_tools() -> TestResult {
    for (reason, recover, tool) in [
        (Some("MAX_TOKENS"), true, false),
        (Some("MAX_TOKENS"), false, true),
        (None, false, false),
        (Some("SAFETY"), false, false),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let server = Server::start(move |_, _| {
            if count.fetch_add(1, Ordering::SeqCst) > 0 && recover {
                return gemini_stream();
            }
            let mut parts = vec![json!({"text":"partial draft"})];
            if tool {
                parts.push(json!({"functionCall":{"name":"search_tools","args":{}}}));
            }
            let mut candidate = json!({"content":{"role":"model","parts":parts}});
            if let Some(reason) = reason {
                candidate["finishReason"] = json!(reason);
            }
            let mut chunk = json!({"candidates":[candidate]});
            {
                chunk["usageMetadata"] =
                    json!({"promptTokenCount":2,"candidatesTokenCount":1,"totalTokenCount":3});
            }
            super::subscription::response(
                StatusCode::OK,
                "text/event-stream",
                format!("data: {chunk}\n\n"),
            )
        })
        .await;
        let (f, worker) = local_key("gemini", "gemini-2.5-flash", &server).await?;
        let session = f.session().await?;
        let AcceptRunOutcome::Accepted(run) = f.submit(session, 60000).await? else {
            return Err("missing run".into());
        };
        let id = run.run.id;
        let row = run_subscription(&f, worker, id, async { Ok(()) }).await?;
        let history = patina_store::session_history::load_history(&f.pool, f.app, session)
            .await?
            .unwrap();
        if recover {
            assert_eq!(row.result, Some(json!({"kind":"text","text":"Hello"})));
            assert!(
                history
                    .items
                    .iter()
                    .any(|item| item.item.to_string().contains("Hello"))
            );
            assert!(
                !history
                    .items
                    .iter()
                    .any(|item| item.item.to_string().contains("partial draft"))
            );
        } else {
            assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
            assert!(history.items.is_empty());
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            if reason == Some("MAX_TOKENS") { 2 } else { 1 }
        );
        assert!(
            !f.events(id)
                .await?
                .iter()
                .any(|(_, kind, _)| kind == "tool.requested")
        );
    }
    Ok(())
}

#[tokio::test]
async fn anthropic_stream_errors_trigger_cooldown_or_overflow_recovery() -> TestResult {
    for overflow in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let server = Server::start(move |_, _| {
            if count.fetch_add(1, Ordering::SeqCst) == usize::from(overflow) {
                let kind = if overflow {
                    "request_too_large"
                } else {
                    "rate_limit_error"
                };
                let event =
                    json!({"type":"error","error":{"type":kind,"message":"private stream detail"}});
                Response::builder()
                    .header("content-type", "text/event-stream")
                    .header("retry-after", "1")
                    .body(Full::new(Bytes::from(format!("data: {event}\n\n"))))
                    .unwrap()
            } else {
                claude_stream()
            }
        })
        .await;
        let (f, worker) = local_key("anthropic", "claude-sonnet-4-6", &server).await?;
        let session = f.session().await?;
        if overflow {
            let AcceptRunOutcome::Accepted(prior) = f
                .submit_input(session, 60000, "prior", &"history ".repeat(4000))
                .await?
            else {
                return Err("missing prior".into());
            };
            let prime = local_worker(&f, &server)?;
            assert_eq!(
                run_subscription(&f, prime, prior.run.id, async { Ok(()) })
                    .await?
                    .status,
                "succeeded"
            );
        }
        let AcceptRunOutcome::Accepted(run) = f.submit(session, 60000).await? else {
            return Err("missing run".into());
        };
        let id = run.run.id;
        let row = run_subscription(&f, worker, id, async { Ok(()) }).await?;
        assert_eq!(row.status, "succeeded", "{overflow:?}");
        let events = f.events(id).await?;
        assert!(!json!(events).to_string().contains("private stream detail"));
        if overflow {
            assert!(
                events
                    .iter()
                    .any(|(_, kind, _)| kind == "context.compacted")
            );
        } else {
            let cooled: bool = query_scalar(
                "SELECT EXISTS(SELECT FROM provider_limit_scope s
                 JOIN provider_credential_limit c ON c.scope_id=s.id
                 JOIN provider_key k ON k.id=c.provider_key_id
                 WHERE k.name=$1 AND s.cooldown_reason='provider_rate_limited')",
            )
            .bind(&f.profile.0)
            .fetch_one(&f.pool)
            .await?;
            assert!(cooled);
        }
    }
    Ok(())
}

async fn verify_retry_prefix(fixture: &Fixture, run: RunId) -> TestResult {
    let prefixes:Vec<(String,i64)>=query_as(
            "SELECT prefix_sha256,prefix_bytes FROM operator_model_call WHERE (application_id,run_id)=($1,$2)")
            .bind(fixture.app.0).bind(run.0).fetch_all(&fixture.pool).await?;
    assert_eq!(prefixes.len(), 2);
    assert_eq!(prefixes[0], prefixes[1]);
    assert_eq!(prefixes[0].0.len(), 64);
    assert!(prefixes[0].1 > 0);
    Ok(())
}

async fn scope_state(f: &Fixture) -> TestResult<(bool, bool)> {
    Ok(query_as(
        "SELECT s.credit_exhausted_at IS NOT NULL,
        s.cooldown_until IS NOT NULL OR s.subscription_window_until IS NOT NULL
        FROM provider_limit_scope s JOIN provider_credential_limit c ON c.scope_id=s.id
        JOIN provider_key k ON k.id=c.provider_key_id WHERE k.name=$1",
    )
    .bind(&f.profile.0)
    .fetch_one(&f.pool)
    .await?)
}

async fn wait_for_credit(f: &Fixture, run: RunId, expected: usize) -> TestResult {
    while f
        .events(run)
        .await?
        .iter()
        .filter(|(_, _, e)| e["limit"]["reason"] == "provider_credit")
        .count()
        < expected
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

#[tokio::test]
async fn provider_credit_prose_is_local_and_validation_echoes_do_not_park() -> TestResult {
    let calls = AtomicUsize::new(0);
    let server = Server::start(move |_, _| {
        let message = match calls.fetch_add(1, Ordering::SeqCst) {
            0 => "Invalid value: out of credits. Your credit balance is too low to access the Anthropic API.",
            1 => "Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits.",
            _ => return claude_stream(),
        };
        super::subscription::response(StatusCode::BAD_REQUEST, "application/json",
            json!({"type":"error","error":{"type":"invalid_request_error","message":message}}).to_string())
    }).await;
    let (f, worker) = local_key("anthropic", "claude-sonnet-4-6", &server).await?;
    let invalid = f.enqueue(60000).await?;
    let row = run_subscription(&f, worker, invalid, async { Ok(()) }).await?;
    assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
    assert_eq!(scope_state(&f).await?, (false, false));

    let parked = f.enqueue(60000).await?;
    let next = f.enqueue(60000).await?;
    let row = Box::pin(run_subscription(
        &f,
        local_worker(&f, &server)?,
        next,
        async {
            wait_for_credit(&f, parked, 1).await?;
            assert_eq!(scope_state(&f).await?, (false, false));
            Ok(())
        },
    ))
    .await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(f.snapshot(parked).await?.status, "waiting_mcp_task");
    Ok(())
}

#[tokio::test]
async fn provider_credit_blocks_queued_runs_until_a_probe_succeeds() -> TestResult {
    use patina_store::limit_waits::{Authority, Resume, resume_with_authority};
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = release.clone();
    let server = Server::start_async(move |_, _| {
        let n = count.fetch_add(1, Ordering::SeqCst);
        let gate = gate.clone();
        async move {
            if n < 2 {
                return super::subscription::response(
                    StatusCode::PAYMENT_REQUIRED,
                    "application/json",
                    r#"{"type":"error","error":{"type":"billing_error"}}"#,
                );
            }
            if n == 2 {
                gate.notified().await;
            }
            claude_stream()
        }
    })
    .await;
    let (f, worker) = local_key("anthropic", "claude-sonnet-4-6", &server).await?;
    let run = f.enqueue(60000).await?;
    let row = Box::pin(run_subscription(&f, worker, run, async {
        wait_for_credit(&f, run, 1).await?;
        let next = f.enqueue(60000).await?;
        for (n, key) in [(1, "still-empty"), (2, "funded")] {
            assert_eq!(scope_state(&f).await?, (true, false));
            assert_eq!(f.snapshot(next).await?.status, "queued");
            assert_eq!(calls.load(Ordering::SeqCst), n);
            assert_eq!(
                resume_with_authority(
                    &f.pool,
                    f.scope(),
                    run,
                    key,
                    patina_contracts::v1::ResumeRunRequest::default(),
                    Authority::Operator,
                )
                .await?,
                Resume::Accepted
            );
            assert_eq!(scope_state(&f).await?, (true, false));
            if n == 1 {
                wait_for_credit(&f, run, 2).await?;
            }
        }
        while calls.load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(scope_state(&f).await?, (true, false));
        assert_eq!(f.snapshot(next).await?.status, "queued");
        release.notify_one();
        while f.snapshot(next).await?.status != "succeeded" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    }))
    .await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(scope_state(&f).await?, (false, false));
    Ok(())
}

fn responses_stream(model: &str, text: &str) -> Response<Full<Bytes>> {
    let body = format!(
        "event: response.created\n\
data: {}\n\n\
event: response.output_text.delta\n\
data: {}\n\n\
event: response.completed\n\
data: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_1","object":"response","model":model,"status":"in_progress"}}),
        json!({"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":text}),
        json!({"type":"response.completed","response":{"id":"resp_1","object":"response","created_at":1_798_725_067,"model":model,"status":"completed","output":[{"id":"msg_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":text}]}],"usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12,"input_tokens_details":{"cached_tokens":0}}}}),
    );
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(Full::new(Bytes::from(body)))
        .unwrap()
}

#[tokio::test]
async fn openai_compatible_worker_reaches_stored_base_url_with_key_and_exact_model_id() -> TestResult
{
    let sealer = ProviderKeySealer::parse(
        "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=",
    )?;
    let model = "qwen4-high@gpu0";
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let server = Server::start(move |request, body| {
        seen.fetch_add(1, Ordering::SeqCst);
        assert_eq!(request.uri().path(), "/custom/v1/responses");
        assert_eq!(request.headers()["authorization"], format!("Bearer {KEY}"));
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["model"], model);
        responses_stream(model, "Hello from local")
    })
    .await;

    let f = Fixture::new(None).await?;
    let name = &f.profile.0;
    let base_url = format!("{}/custom/v1", server.base);
    query(
        "UPDATE provider_key SET provider = 'openai_compatible', base_url = $2,
                sealed_secret = $3, models = $4
         WHERE name = $1",
    )
    .bind(name)
    .bind(&base_url)
    .bind(sealer.seal(name, KEY)?)
    .bind(json!([{
        "id": model, "displayName": null, "efforts": [],
        "capabilities": {"contextWindow": 32_768}
    }]))
    .execute(&f.pool)
    .await?;
    query("UPDATE profile_revision SET settings = jsonb_build_object('model', $2::text) WHERE profile_id = $1")
        .bind(name)
        .bind(model)
        .execute(&f.pool)
        .await?;

    let run = f.enqueue(60_000).await?;
    let key = ProviderKey::parse(
        "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT",
    )?;
    let worker = f.worker_with_key(Some(key));
    let row = run_subscription(&f, worker, run, std::future::ready(Ok(()))).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(
        row.result,
        Some(json!({"kind": "text", "text": "Hello from local"}))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn openai_compatible_run_without_context_window_fails_before_any_request() -> TestResult {
    let sealer = ProviderKeySealer::parse(
        "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=",
    )?;
    let model = "ollama-plain";
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let server = Server::start(move |_, _| {
        seen.fetch_add(1, Ordering::SeqCst);
        responses_stream(model, "should not run")
    })
    .await;

    let f = Fixture::new(None).await?;
    let name = &f.profile.0;
    let base_url = format!("{}/v1", server.base);
    query(
        "UPDATE provider_key SET provider = 'openai_compatible', base_url = $2,
                sealed_secret = $3, models = $4
         WHERE name = $1",
    )
    .bind(name)
    .bind(&base_url)
    .bind(sealer.seal(name, KEY)?)
    .bind(json!([{"id": model, "displayName": null, "efforts": []}]))
    .execute(&f.pool)
    .await?;
    query("UPDATE profile_revision SET settings = jsonb_build_object('model', $2::text) WHERE profile_id = $1")
        .bind(name)
        .bind(model)
        .execute(&f.pool)
        .await?;

    let run = f.enqueue(60_000).await?;
    let key = ProviderKey::parse(
        "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT",
    )?;
    let worker = f.worker_with_key(Some(key));
    let row = run_subscription(&f, worker, run, std::future::ready(Ok(()))).await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("unsupported_capability"));
    let message: String = query_scalar("SELECT failure_message FROM run WHERE id = $1")
        .bind(run.0)
        .fetch_one(&f.pool)
        .await?;
    assert!(message.contains(model), "{message}");
    assert!(message.contains("provider key"), "{message}");
    assert!(message.contains("new session"), "{message}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    Ok(())
}
