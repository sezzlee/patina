use std::time::Duration;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::Uuid;

use super::*;

const KEY: &str = "fixture-key-123456789";
const ADMIN: &str = "fixture-admin-token";

#[tokio::test]
async fn provider_key_create_verifies_anthropic_and_gemini_and_profiles_use_discovered_models() {
    let database_url = zeroize::Zeroizing::new(std::env::var("TEST_DATABASE_URL").unwrap());
    let pool = patina_store::connect(&database_url).await.unwrap();
    patina_store::migrate(&pool).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let stubs = Router::new()
            .route("/v1/models", get(anthropic_models))
            .route("/v1beta/models", get(gemini_models));
        axum::serve(listener, stubs).await.unwrap();
    });

    let private = patina_providers::provider_key::ProviderKey::parse(
        "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT",
    )
    .unwrap();
    let sealer = ProviderKeySealer::parse(
        "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=",
    )
    .unwrap();
    let mut config = ProviderKeysAdmin::new(sealer, base.parse().unwrap()).unwrap();
    config.verifier = config.verifier.with_test_endpoints(
        &format!("{base}/v1/models"),
        &format!("{base}/v1beta/models"),
    );
    let router = crate::router_with_admin_provider_keys(
        pool.clone(),
        Duration::from_millis(50),
        Some(ADMIN),
        Some(config),
    );
    for (provider, model) in [
        ("anthropic", "claude-sonnet-4-6"),
        ("gemini", "gemini-2.5-flash"),
    ] {
        let name = format!("key-{}", Uuid::now_v7());
        let path = "/admin/v1/provider-keys";
        let (status, rejected) = post(
            &router,
            path,
            json!({"name": name, "provider": provider, "secret": "invalid-fixture-key-123456789"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(rejected["code"], "invalid_request");
        assert_eq!(rejected["message"], "The provider rejected the key.");
        let (status, created) = post(
            &router,
            path,
            json!({"name": name, "provider": provider, "secret": KEY}),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        let reference = format!("apikey:{name}");
        assert_eq!(created["credentialRef"], reference);
        assert_eq!(created["provider"], provider);
        let caps = if provider == "anthropic" {
            json!({"contextWindow":500_000,"maxOutputTokens":128})
        } else {
            json!({"inputTokenLimit":900_000,"maxOutputTokens":128,"thinkingSupported":false,"thinkingMode":"disabled"})
        };
        assert_eq!(
            created["models"],
            json!([{
                "id":model,"displayName":null,"efforts":[],"quota":null,"capabilities":caps
            }])
        );
        assert!(!created.to_string().contains(KEY));
        let (ciphertext, key_id): (Vec<u8>, String) =
            sqlx::query_as("SELECT sealed_secret, key_id FROM provider_key WHERE name = $1 AND models_refreshed_at IS NOT NULL")
                .bind(&name)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            private
                .open_provider_key(&name, &key_id, &ciphertext)
                .unwrap()
                .as_str(),
            KEY
        );

        check_model_policy(&router, &name, &reference, model, provider).await;
    }
    server.abort();
}

async fn check_model_policy(
    router: &Router,
    name: &str,
    reference: &str,
    model: &str,
    provider: &str,
) {
    let profile_path = format!("/admin/v1/profiles/{name}/revisions");
    let mut profile = json!({
        "displayName": name, "adapterKind": "agent", "adapter": "patina",
        "credentialRef": reference, "settings": {"model": "undiscovered"},
        "capabilities": {"textStreaming":true,"tools":false,"approvals":false,
            "structuredOutput":true},
        "limits": {"deadlineMs": 1000, "maxOutputTokens": 128}
    });
    let (status, _) = post(router, &profile_path, profile.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    profile["settings"]["model"] = json!(model);
    profile["limits"]["maxOutputTokens"] = json!(129);
    let (status, error) = post(router, &profile_path, profile.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        error["message"],
        format!(
            "The request is not valid: limits.maxOutputTokens (model {model} supports at most 128)."
        )
    );
    profile["limits"]["maxOutputTokens"] = json!(128);
    if provider == "gemini" {
        profile["settings"]["effort"] = json!("high");
        let (status, error) = post(router, &profile_path, profile.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            error["message"],
            "The request is not valid: settings.effort."
        );
        profile["settings"]
            .as_object_mut()
            .unwrap()
            .remove("effort");
    }
    let (status, published) = post(router, &profile_path, profile).await;
    assert_eq!(status, StatusCode::CREATED, "{published}");
    assert_eq!(published["credentialRef"], reference);
}

async fn anthropic_models(headers: HeaderMap, uri: axum::http::Uri) -> Response {
    assert_eq!(headers["anthropic-version"], "2023-06-01");
    if headers["x-api-key"] == KEY {
        if uri.query().is_none() {
            return Json(
                json!({"data":[{"id":"claude-image"}],"has_more":true,"last_id":"claude-image"}),
            )
            .into_response();
        }
        assert_eq!(uri.query(), Some("after_id=claude-image"));
        Json(json!({"data": [{"id":"claude-sonnet-4-6","max_input_tokens":500_000,"max_tokens":128}]})).into_response()
    } else {
        StatusCode::UNAUTHORIZED.into_response()
    }
}

async fn gemini_models(headers: HeaderMap, uri: axum::http::Uri) -> Response {
    if headers["x-goog-api-key"] == KEY {
        if uri.query().is_none() {
            return Json(json!({"models":[{"name":"models/embed","supportedGenerationMethods":["embedContent"]}],"nextPageToken":"page2"})).into_response();
        }
        assert_eq!(uri.query(), Some("pageToken=page2"));
        Json(json!({"models": [
            {"name":"models/gemini-2.5-flash","inputTokenLimit":900_000,"outputTokenLimit":128,"thinking":false,"supportedGenerationMethods":["generateContent"]},
            {"name":"models/gemini-embedding","supportedGenerationMethods":["embedContent"]}
        ]}))
        .into_response()
    } else {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":{"details":[{"reason":"API_KEY_INVALID"}]}})),
        )
            .into_response()
    }
}

async fn post(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::post(path)
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}
