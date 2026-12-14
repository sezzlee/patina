use std::sync::atomic::AtomicUsize;

use http_body_util::Full;
use hyper::{Response, StatusCode, body::Bytes};
use patina_providers::provider_key::{ProviderKey, ProviderKeySealer};

use super::{
    subscription::{Server, claude_stream, run_subscription},
    *,
};

const KEY: &str = "fixture-key-123456789";

#[path = "long_box.rs"]
mod long_box;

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
        let key = ProviderKey::parse(
            "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT",
        )?;
        let worker = fixture
            .worker_with_key(Some(key))
            .with_api_key_test_host(server.base.clone());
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
        assert!(
            priced,
            "catalog should price the {provider} call with reported usage"
        );
        let cooldown: bool = query_scalar(
            "SELECT scope.cooldown_until IS NOT NULL AND scope.cooldown_reason = 'provider_rate_limited'
             FROM provider_credential_limit mapped
             JOIN provider_limit_scope scope ON scope.id = mapped.scope_id
             WHERE mapped.provider_key_id = $1",
        ).bind(key_id).fetch_one(&fixture.pool).await?;
        assert!(cooldown);
    }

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
