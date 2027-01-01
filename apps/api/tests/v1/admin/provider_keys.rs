use std::time::Duration;

use axum::{
    Json, Router,
    http::{HeaderMap, Method, Request, StatusCode, header},
    response::IntoResponse as _,
    routing::get,
};
use patina_api::{ProviderKeysAdmin, router_with_admin, router_with_admin_provider_keys};
use patina_providers::provider_key::ProviderKeySealer;
use patina_worker::ProviderKey;
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions, query, query_as, query_scalar};
use tokio::{net::TcpListener, task::JoinHandle};
use url::Url;

use super::{ADMIN_KEY, ADMIN_UNAUTHENTICATED, Fixture, TestResult, call};

const PATH: &str = "/admin/v1/provider-keys";
const PUBLIC_KEY: &str = "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=";
const PRIVATE_KEY: &str =
    "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT";
const FIRST: &str = "sk-fixture-create-test-1111";
const SECOND: &str = "sk-fixture-replace-test-2222";
const REJECTED: &str = "sk-fixture-rejected-key-3333";
const FORBIDDEN: &str = "sk-fixture-forbidden-key-4444";
const UNAVAILABLE: &str = "sk-fixture-unavailable-key-5555";
const REDIRECT: &str = "sk-fixture-redirect-key-6666";
const UNREADABLE: &str = "sk-fixture-unreadable-body-7777";

struct Stub(JoinHandle<std::io::Result<()>>);

impl Drop for Stub {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn admin(pool: &PgPool) -> TestResult<(Router, Stub)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = Url::parse(&format!(
        "http://{}/configured/v1///",
        listener.local_addr()?
    ))?;
    let app = Router::new()
        .route("/configured/v1/models", get(stub_models))
        .route("/would-follow", get(|| async { Json(json!({"data": []})) }));
    let task = tokio::spawn(async move { axum::serve(listener, app).await });
    let admin = ProviderKeysAdmin::new(ProviderKeySealer::parse(PUBLIC_KEY)?, base)?;
    Ok((
        router_with_admin_provider_keys(
            pool.clone(),
            Duration::from_millis(500),
            Some(ADMIN_KEY),
            Some(admin),
        ),
        Stub(task),
    ))
}

async fn stub_models(headers: HeaderMap) -> axum::response::Response {
    let key = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    match key {
        Some(FIRST) => Json(json!({"data": [
            {"id": "z-model"}, {"id": "text-embedding-3-small"}, {"id": "a-model"},
            {"id": "gpt-4o-realtime-preview"}, {"id": "z-model"}, {"id": "gpt-image-1"},
            {"id": "dall-e-3"}, {"id": FIRST}
        ]}))
        .into_response(),
        Some(SECOND) => Json(json!({"data": [{"id": "updated-model"}]})).into_response(),
        Some(FORBIDDEN) => StatusCode::FORBIDDEN.into_response(),
        Some(UNAVAILABLE) => StatusCode::TOO_MANY_REQUESTS.into_response(),
        Some(REDIRECT) => {
            (StatusCode::FOUND, [(header::LOCATION, "/would-follow")]).into_response()
        }
        Some(UNREADABLE) => "not json".into_response(),
        _ => StatusCode::UNAUTHORIZED.into_response(),
    }
}

async fn send(
    router: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> TestResult<super::super::Reply> {
    let reply = call(
        router,
        Request::builder()
            .method(method)
            .uri(path)
            .header(header::AUTHORIZATION, format!("Bearer {ADMIN_KEY}")),
        body,
    )
    .await?;
    let output = reply.json.to_string();
    for secret in [
        FIRST,
        SECOND,
        REJECTED,
        FORBIDDEN,
        UNAVAILABLE,
        REDIRECT,
        UNREADABLE,
    ] {
        assert!(!output.contains(secret));
    }
    assert!(!output.contains("sealedSecret"));
    assert!(!output.contains("keyId"));
    Ok(reply)
}

fn create_body(name: &str, secret: &str) -> Value {
    json!({"name": name, "provider": "openai", "secret": secret})
}

async fn list_row(router: &Router, name: &str) -> TestResult<Option<Value>> {
    let reply = send(router, Method::GET, PATH, None).await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(reply.json.as_object().map(serde_json::Map::len), Some(1));
    Ok(reply.json["keys"]
        .as_array()
        .ok_or("expected keys")?
        .iter()
        .find(|row| row["name"] == name)
        .cloned())
}

fn assert_active(reply: &Value, name: &str, hint: &str, ids: &[&str]) -> TestResult {
    for field in ["createdAt", "updatedAt", "verifiedAt", "checkedAt"] {
        let time = reply[field].as_str().ok_or("missing timestamp")?;
        assert_eq!(time.len(), 24);
        assert!(time.ends_with('Z'));
        assert!(chrono::DateTime::parse_from_rfc3339(time).is_ok());
    }
    assert_eq!(
        *reply,
        json!({
            "name": name, "provider": "openai", "baseUrl": null, "contextWindows": {},
            "credentialRef": format!("apikey:{name}"),
            "hint": hint, "status": "active", "verifiedAt": reply["verifiedAt"],
            "checkedAt": reply["checkedAt"], "checkRequested": false, "lastUsedAt": null,
            "models": ids.iter().map(|id| json!({"id": id, "displayName": null, "efforts": [], "quota": null})).collect::<Vec<_>>(),
            "createdAt": reply["createdAt"], "updatedAt": reply["updatedAt"],
        })
    );
    Ok(())
}

async fn stored_seal(pool: &PgPool, name: &str) -> TestResult<(Option<String>, Option<Vec<u8>>)> {
    Ok(
        query_as("SELECT key_id, sealed_secret FROM provider_key WHERE name = $1")
            .bind(name)
            .fetch_one(pool)
            .await?,
    )
}

fn assert_worker_opens(
    name: &str,
    row: &(Option<String>, Option<Vec<u8>>),
    expected: &str,
) -> TestResult {
    let key = ProviderKey::parse(PRIVATE_KEY)?;
    let id = row.0.as_deref().ok_or("missing key ID")?;
    let sealed = row.1.as_deref().ok_or("missing seal")?;
    assert_eq!(id, "fixture-v1");
    assert_eq!(
        key.open_provider_key(name, id, sealed)
            .ok_or("worker could not open the seal")?
            .as_str(),
        expected
    );
    assert!(key.open_provider_key("another-name", id, sealed).is_none());
    Ok(())
}

#[tokio::test]
async fn worker_can_open_provider_keys_during_their_lifecycle() -> TestResult {
    let fixture = Fixture::new().await?;
    let (router, _stub) = admin(&fixture.pool).await?;
    let name = &fixture.profile;
    let item = format!("{PATH}/{name}");
    let secret_path = format!("{item}/secret");
    let created = send(
        &router,
        Method::POST,
        PATH,
        Some(create_body(name, &format!(" \t{FIRST}\u{feff}"))),
    )
    .await?;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.headers[header::CACHE_CONTROL], "no-store");
    assert_active(&created.json, name, "1111", &["a-model", "z-model"])?;
    assert_eq!(list_row(&router, name).await?, Some(created.json.clone()));

    let first = stored_seal(&fixture.pool, name).await?;
    assert_worker_opens(name, &first, FIRST)?;
    let has_default_scope: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM provider_key k
         JOIN provider_credential_limit c ON k.id = c.provider_key_id
         JOIN provider_limit_scope s ON c.scope_id = s.id
         WHERE k.name = $1 AND c.shared_scope_id IS NULL AND c.subscription_account_id IS NULL
           AND s.max_concurrent IS NULL AND s.cooldown_until IS NULL)",
    )
    .bind(name)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(has_default_scope);
    let duplicate = send(&router, Method::POST, PATH, Some(create_body(name, FIRST))).await?;
    duplicate.assert_error(
        StatusCode::CONFLICT,
        "conflict",
        "A provider key with this name exists.",
    );

    let replaced = send(
        &router,
        Method::PUT,
        &secret_path,
        Some(json!({"secret": SECOND})),
    )
    .await?;
    assert_eq!(replaced.status, StatusCode::OK);
    assert_eq!(replaced.headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(replaced.json["createdAt"], created.json["createdAt"]);
    assert_active(&replaced.json, name, "2222", &["updated-model"])?;
    let second = stored_seal(&fixture.pool, name).await?;
    assert_ne!(first, second);
    assert_worker_opens(name, &second, SECOND)?;

    let reference = format!("apikey:{name}");
    query("UPDATE profile_revision SET credential_ref = $2 WHERE profile_id = $1 AND revision = 1")
        .bind(name)
        .bind(&reference)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        send(&router, Method::DELETE, &item, None).await?.status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(stored_seal(&fixture.pool, name).await?, (None, None));
    let still_referenced: String = query_scalar(
        "SELECT credential_ref FROM profile_revision WHERE profile_id = $1 AND revision = 1",
    )
    .bind(name)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(still_referenced, reference);
    let revoked = list_row(&router, name)
        .await?
        .ok_or("revoked key missing")?;
    let mut expected = replaced.json;
    expected["status"] = json!("revoked");
    expected["updatedAt"] = revoked["updatedAt"].clone();
    assert_eq!(revoked, expected);
    assert_eq!(
        send(&router, Method::DELETE, &item, None).await?.status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(list_row(&router, name).await?, Some(revoked));

    let restored = send(
        &router,
        Method::PUT,
        &secret_path,
        Some(json!({"secret": UNREADABLE})),
    )
    .await?;
    assert_eq!(restored.status, StatusCode::OK);
    assert_active(&restored.json, name, "7777", &[])?;
    assert!(
        query_scalar::<_, bool>(
            "SELECT models_refreshed_at IS NULL FROM provider_key WHERE name = $1"
        )
        .bind(name)
        .fetch_one(&fixture.pool)
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn a_check_request_is_queued_for_live_keys_and_a_rejected_key_is_listed_as_rejected()
-> TestResult {
    let fixture = Fixture::new().await?;
    let (router, _stub) = admin(&fixture.pool).await?;
    let name = &fixture.profile;
    let check = format!("{PATH}/{name}/check");
    send(&router, Method::POST, &check, None)
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The provider key was not found.",
        );
    send(&router, Method::POST, PATH, Some(create_body(name, FIRST))).await?;

    let queued = send(&router, Method::POST, &check, None).await?;
    assert_eq!(queued.status, StatusCode::NO_CONTENT);
    assert_eq!(queued.headers[header::CACHE_CONTROL], "no-store");
    let row = list_row(&router, name).await?.ok_or("key missing")?;
    assert_eq!(
        (&row["status"], &row["checkRequested"]),
        (&json!("active"), &json!(true))
    );

    query("UPDATE provider_key SET rejected_at = now(), check_requested_at = NULL WHERE name = $1")
        .bind(name)
        .execute(&fixture.pool)
        .await?;
    let row = list_row(&router, name).await?.ok_or("key missing")?;
    assert_eq!(
        (&row["status"], &row["checkRequested"]),
        (&json!("rejected"), &json!(false))
    );
    assert!(row["verifiedAt"].is_string());

    send(&router, Method::DELETE, &format!("{PATH}/{name}"), None).await?;
    let row = list_row(&router, name).await?.ok_or("key missing")?;
    assert_eq!(row["status"], "revoked");
    send(&router, Method::POST, &check, None)
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The provider key was not found.",
        );
    Ok(())
}

#[tokio::test]
async fn rejected_unavailable_and_redirecting_providers_do_not_write() -> TestResult {
    let fixture = Fixture::new().await?;
    let (router, _stub) = admin(&fixture.pool).await?;
    let active = format!("{}-active", fixture.profile);
    let created = send(
        &router,
        Method::POST,
        PATH,
        Some(create_body(&active, FIRST)),
    )
    .await?;
    assert_eq!(created.status, StatusCode::CREATED);
    let original = stored_seal(&fixture.pool, &active).await?;
    for (secret, status, code, message) in [
        (
            REJECTED,
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The provider rejected the key.",
        ),
        (
            FORBIDDEN,
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The provider rejected the key.",
        ),
        (
            UNAVAILABLE,
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "The provider could not be reached to verify the key.",
        ),
        (
            REDIRECT,
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "The provider could not be reached to verify the key.",
        ),
    ] {
        send(
            &router,
            Method::POST,
            PATH,
            Some(create_body(&fixture.profile, secret)),
        )
        .await?
        .assert_error(status, code, message);
        send(
            &router,
            Method::PUT,
            &format!("{PATH}/{active}/secret"),
            Some(json!({"secret": secret})),
        )
        .await?
        .assert_error(status, code, message);
    }
    assert_eq!(list_row(&router, &fixture.profile).await?, None);
    assert_eq!(
        send(
            &router,
            Method::DELETE,
            &format!("{PATH}/{}", fixture.profile),
            None
        )
        .await?
        .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(list_row(&router, &active).await?, Some(created.json));
    assert_eq!(stored_seal(&fixture.pool, &active).await?, original);
    send(
        &router,
        Method::PUT,
        &format!("{PATH}/{}/secret", fixture.profile),
        Some(json!({"secret": REJECTED})),
    )
    .await?
    .assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The provider key was not found.",
    );
    Ok(())
}

#[tokio::test]
async fn provider_keys_require_admin_auth_sealing_and_valid_fields() -> TestResult {
    // These requests must return before checking out a connection or contacting the provider.
    let pool = PgPoolOptions::new().connect_lazy("postgres://unused@127.0.0.1/unused")?;
    let unconfigured = router_with_admin(pool.clone(), Duration::from_millis(500), Some(ADMIN_KEY));
    let name = "fixture";
    let item = format!("{PATH}/{name}");
    let secret_path = format!("{item}/secret");
    let windows_path = format!("{item}/context-windows");
    let check_path = format!("{item}/check");
    for (method, path) in [
        (Method::GET, PATH),
        (Method::POST, PATH),
        (Method::PUT, secret_path.as_str()),
        (Method::PUT, windows_path.as_str()),
        (Method::DELETE, item.as_str()),
        (Method::POST, check_path.as_str()),
    ] {
        call(
            &unconfigured,
            Request::builder().method(method.clone()).uri(path),
            None,
        )
        .await?
        .assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            ADMIN_UNAUTHENTICATED,
        );
        send(&unconfigured, method, path, None).await?.assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_capability",
            "This instance cannot seal provider keys.",
        );
    }

    let configured = ProviderKeysAdmin::new(
        ProviderKeySealer::parse(PUBLIC_KEY)?,
        Url::parse("http://127.0.0.1:1/v1")?,
    )?;
    let router = router_with_admin_provider_keys(
        pool,
        Duration::from_millis(500),
        Some(ADMIN_KEY),
        Some(configured),
    );
    assert_invalid_create_requests(&router, name).await?;
    assert_invalid_context_windows(&router, &windows_path).await?;
    send(
        &router,
        Method::PUT,
        &secret_path,
        Some(json!({"secret": 17})),
    )
    .await?
    .assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: secret.",
    );
    for (method, path, body) in [
        (
            Method::PUT,
            format!("{PATH}/Invalid/secret"),
            Some(json!({"secret": FIRST})),
        ),
        (
            Method::PUT,
            format!("{PATH}/Invalid/context-windows"),
            Some(json!({"contextWindows": {}})),
        ),
        (Method::DELETE, format!("{PATH}/Invalid"), None),
    ] {
        send(&router, method, &path, body).await?.assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The request is not valid: request.",
        );
    }
    Ok(())
}

async fn assert_invalid_create_requests(router: &Router, name: &str) -> TestResult {
    for (body, path) in [
        (create_body("Invalid", FIRST), "name"),
        (create_body(&"a".repeat(64), FIRST), "name"),
        (
            json!({"name": name, "provider": "mistral", "secret": FIRST}),
            "provider",
        ),
        (
            json!({"name": name, "provider": "openai", "secret": {}}),
            "secret",
        ),
        (json!({"name": name, "provider": "openai"}), "secret"),
        (create_body(name, "too short"), "secret"),
        (create_body(FIRST, FIRST), "secret"),
        (
            json!({"name": name, "provider": "openai", "secret": FIRST, "baseUrl": "http://127.0.0.1:8080/v1"}),
            "baseUrl",
        ),
        (
            json!({"name": name, "provider": "openai_compatible", "secret": FIRST}),
            "baseUrl",
        ),
        (
            json!({"name": name, "provider": "openai_compatible", "secret": FIRST, "baseUrl": format!("http://127.0.0.1:8080/{}", "a".repeat(2040))}),
            "baseUrl",
        ),
        (
            json!({"name": name, "provider": "openai_compatible", "secret": FIRST, "baseUrl": "ftp://127.0.0.1:8080/v1"}),
            "baseUrl",
        ),
        (
            json!({"name": name, "provider": "openai_compatible", "secret": FIRST, "baseUrl": "http://169.254.169.254/v1"}),
            "baseUrl",
        ),
        (
            json!({"name": name, "provider": "openai_compatible", "secret": FIRST, "baseUrl": "http://8.8.8.8/v1"}),
            "baseUrl",
        ),
        (
            json!({"name": name, "provider": "openai_compatible", "secret": FIRST, "baseUrl": format!("http://127.0.0.1:8080/{FIRST}")}),
            "secret",
        ),
        (
            json!({"name": name, "provider": "openai", "secret": FIRST, "extra": "nope"}),
            "request",
        ),
        (json!(["openai", FIRST]), "request"),
    ] {
        send(router, Method::POST, PATH, Some(body))
            .await?
            .assert_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                &format!("The request is not valid: {path}."),
            );
    }
    Ok(())
}

async fn assert_invalid_context_windows(router: &Router, windows_path: &str) -> TestResult {
    let too_many = (0..=200)
        .map(|i| (format!("m-{i}"), json!(1024)))
        .collect::<serde_json::Map<String, Value>>();
    for (body, path) in [
        (json!({}), "contextWindows"),
        (json!({"contextWindows": []}), "contextWindows"),
        (
            json!({"contextWindows": {"bad model": 1024}}),
            "contextWindows",
        ),
        (
            json!({"contextWindows": {"qwen4@gpu0": 0}}),
            "contextWindows",
        ),
        (
            json!({"contextWindows": {"qwen4@gpu0": -1}}),
            "contextWindows",
        ),
        (
            json!({"contextWindows": {"qwen4@gpu0": 16_000_001}}),
            "contextWindows",
        ),
        (
            json!({"contextWindows": {"qwen4@gpu0": "1024"}}),
            "contextWindows",
        ),
        (json!({"contextWindows": too_many}), "contextWindows"),
        (json!({"contextWindows": {}, "extra": true}), "request"),
    ] {
        send(router, Method::PUT, windows_path, Some(body))
            .await?
            .assert_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                &format!("The request is not valid: {path}."),
            );
    }
    Ok(())
}

async fn start_compatible_models_stub() -> TestResult<(std::net::SocketAddr, Stub)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let app = Router::new().route(
        "/compat/v1/models",
        get(|headers: HeaderMap| async move {
            let key = headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "));
            match key {
                Some(FIRST) => Json(json!({"data": [
                    {"id": "qwen4@gpu0", "meta": {"n_ctx": 65_536}},
                    {"id": "ollama-plain"}
                ]}))
                .into_response(),
                Some(SECOND) => Json(json!({"data": [
                    {"id": "qwen4@gpu0"},
                    {"id": "ollama-plain"}
                ]}))
                .into_response(),
                Some(UNREADABLE) => Json(json!({"data": []})).into_response(),
                _ => StatusCode::UNAUTHORIZED.into_response(),
            }
        }),
    );
    Ok((
        addr,
        Stub(tokio::spawn(
            async move { axum::serve(listener, app).await },
        )),
    ))
}

#[tokio::test]
async fn compatible_provider_key_lifecycle_and_context_windows_route() -> TestResult {
    let fixture = Fixture::new().await?;
    let (router, _stub) = admin(&fixture.pool).await?;
    let (addr, _compat) = start_compatible_models_stub().await?;
    let raw_base = format!("http://{addr}/compat/v1///");
    let normalized = format!("http://{addr}/compat/v1");
    let name = format!("compat-{}", fixture.profile);
    let create_compat = |secret: &str| json!({"name": name, "provider": "openai_compatible", "baseUrl": raw_base, "secret": secret});

    let unavailable = send(&router, Method::POST, PATH, Some(create_compat(UNREADABLE))).await?;
    unavailable.assert_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "The server did not return a usable model list from <base URL>/models.",
    );
    assert!(!unavailable.json.to_string().contains(&addr.to_string()));

    let created = send(&router, Method::POST, PATH, Some(create_compat(FIRST))).await?;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.json);
    assert_eq!(created.json["provider"], "openai_compatible");
    assert_eq!(created.json["baseUrl"], normalized);
    assert_eq!(created.json["contextWindows"], json!({}));

    send(
        &router,
        Method::POST,
        &format!("/admin/v1/profiles/{name}/revisions"),
        Some(json!({
            "displayName": "Local", "adapterKind": "agent", "adapter": "patina",
            "credentialRef": format!("apikey:{name}"), "settings": {"model": "ollama-plain"},
            "capabilities": {"textStreaming": true, "tools": false, "approvals": false, "structuredOutput": false},
            "limits": {"maxOutputTokens": 128},
        })),
    )
    .await?
    .assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: settings.model (context window for model ollama-plain must be set on the provider key).",
    );

    exercise_context_windows(&router, &name).await?;

    let replaced = send(
        &router,
        Method::PUT,
        &format!("{PATH}/{name}/secret"),
        Some(json!({"secret": SECOND})),
    )
    .await?;
    assert_eq!(replaced.status, StatusCode::OK, "{}", replaced.json);
    assert_eq!(replaced.json["baseUrl"], normalized);
    assert_eq!(
        replaced.json["contextWindows"],
        json!({"ollama-plain": 65_536})
    );
    let qwen = replaced.json["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "qwen4@gpu0")
        .unwrap();
    assert_eq!(qwen["capabilities"]["contextWindow"], 65_536);

    send(
        &router,
        Method::PUT,
        &format!("{PATH}/{name}/secret"),
        Some(json!({"secret": SECOND, "baseUrl": normalized})),
    )
    .await?
    .assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: request.",
    );
    Ok(())
}

async fn exercise_context_windows(router: &Router, name: &str) -> TestResult {
    let windows_path = format!("{PATH}/{name}/context-windows");
    let updated = send(
        router,
        Method::PUT,
        &windows_path,
        Some(json!({"contextWindows": {"ollama-plain": 32_768, "qwen4@gpu0": 16_384}})),
    )
    .await?;
    assert_eq!(updated.status, StatusCode::OK, "{}", updated.json);
    assert_eq!(updated.headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(
        updated.json["contextWindows"],
        json!({"ollama-plain": 32_768, "qwen4@gpu0": 16_384})
    );

    let cleared = send(
        router,
        Method::PUT,
        &windows_path,
        Some(json!({"contextWindows": {"ollama-plain": 65_536}})),
    )
    .await?;
    assert_eq!(cleared.status, StatusCode::OK);
    assert_eq!(
        cleared.json["contextWindows"],
        json!({"ollama-plain": 65_536})
    );

    send(
        router,
        Method::PUT,
        &format!("{PATH}/no-such-key/context-windows"),
        Some(json!({"contextWindows": {"ollama-plain": 32_768}})),
    )
    .await?
    .assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The provider key was not found.",
    );

    let hosted = format!("{name}-hosted");
    let created = send(
        router,
        Method::POST,
        PATH,
        Some(create_body(&hosted, FIRST)),
    )
    .await?;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.json);
    send(
        router,
        Method::PUT,
        &format!("{PATH}/{hosted}/context-windows"),
        Some(json!({"contextWindows": {"text": 32_768}})),
    )
    .await?
    .assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: contextWindows.",
    );
    Ok(())
}
