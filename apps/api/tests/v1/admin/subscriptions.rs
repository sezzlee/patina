use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    http::{Request, StatusCode, request::Builder},
    response::IntoResponse,
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use patina_api::router_with_admin;
use patina_providers::chatgpt::{ChatGptAuth, ChatGptBackend};
use patina_store::subscriptions::{
    SealedSignIn, SignInUpdate, SubscriptionChore, claim_subscription_chore,
    complete_subscription_login, record_subscription_login_code, release_subscription_chore,
};
use patina_worker::{SubscriptionKeeper, SubscriptionKey};
use serde_json::{Value, json};
use sqlx::{PgPool, query, query_as, query_scalar};
use tokio::{net::TcpListener, sync::Notify, time::timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{ADMIN_KEY, ADMIN_UNAUTHENTICATED, Fixture, TestResult, call};

const PATH: &str = "/admin/v1/subscriptions";
const USER_CODE: &str = "ABCD-EFGH";
const DEVICE_ID: &str = "private-device-id";
const REFRESH_TOKEN: &str = "private-refresh-token";
const ROTATED_TOKEN: &str = "private-rotated-token";
const AUTHORIZATION_CODE: &str = "private-authorization-code";
const CODE_VERIFIER: &str = "private-code-verifier";
const ACCOUNT_ID: &str = "private-account-id";

fn admin(fixture: &Fixture) -> Router {
    router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    )
}

fn authorized(request: Builder) -> Builder {
    request.header("authorization", format!("Bearer {ADMIN_KEY}"))
}

fn no_token_material(body: &Value, access_token: &str) {
    let body = body.to_string();
    for secret in [
        DEVICE_ID,
        REFRESH_TOKEN,
        ROTATED_TOKEN,
        AUTHORIZATION_CODE,
        CODE_VERIFIER,
        ACCOUNT_ID,
        access_token,
        "sealedAuth",
        "accessToken",
        "refreshToken",
        "chatgptAccountId",
        "providerAccountId",
    ] {
        assert!(!body.contains(secret));
    }
}

async fn list_account(router: &Router, name: &str) -> TestResult<Value> {
    let reply = call(router, authorized(Request::get(PATH)), None).await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["cache-control"], "no-store");
    let accounts = reply.json["accounts"]
        .as_array()
        .ok_or("expected accounts")?;
    accounts
        .iter()
        .find(|row| row["name"] == name)
        .cloned()
        .ok_or_else(|| "fixture account was missing".into())
}

async fn create_account(router: &Router, pool: &PgPool, name: &str) -> TestResult<Uuid> {
    let reply = call(
        router,
        authorized(Request::post(PATH)),
        Some(json!({"name": name, "provider": "chatgpt"})),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::CREATED);
    assert_eq!(reply.headers["cache-control"], "no-store");
    let created_at = reply.json["createdAt"]
        .as_str()
        .ok_or("expected createdAt")?;
    assert!(created_at.ends_with('Z') && created_at.len() == 24);
    assert!(DateTime::parse_from_rfc3339(created_at).is_ok());
    assert_eq!(
        reply.json,
        json!({
            "name": name, "provider": "chatgpt", "credentialRef": format!("chatgpt:{name}"),
            "status": "awaiting_login", "planType": null, "login": null,
            "rateLimits": null, "models": [], "refreshedAt": null, "refreshRequested": false,
            "lastUsedAt": null, "createdAt": created_at,
        })
    );
    Ok(
        query_scalar("SELECT id FROM subscription_account WHERE name = $1")
            .bind(name)
            .fetch_one(pool)
            .await?,
    )
}

fn access_token() -> String {
    let claims = json!({
        "exp": (Utc::now() + chrono::Duration::hours(1)).timestamp(),
        "https://api.openai.com/auth": {"chatgpt_account_id": ACCOUNT_ID},
    });
    format!(
        "e30.{}.synthetic",
        URL_SAFE_NO_PAD.encode(claims.to_string())
    )
}

#[derive(Default)]
struct DeviceFlow {
    polling: Notify,
    approve: Notify,
    exchanging: Notify,
    finish: Notify,
}

async fn stub(
    flow: Arc<DeviceFlow>,
    access_token: String,
) -> TestResult<(String, tokio::task::JoinHandle<std::io::Result<()>>)> {
    let poll_flow = Arc::clone(&flow);
    let router = Router::new()
        .route("/api/accounts/deviceauth/usercode", post(|| async {
            Json(json!({
                "device_auth_id": DEVICE_ID, "user_code": USER_CODE, "interval": 1, "expires_in": 120,
            }))
        }))
        .route("/api/accounts/deviceauth/token", post(move |Json(body): Json<Value>| {
            let flow = Arc::clone(&poll_flow);
            async move {
                if body != json!({"device_auth_id": DEVICE_ID, "user_code": USER_CODE}) {
                    return StatusCode::BAD_REQUEST.into_response();
                }
                flow.polling.notify_one();
                flow.approve.notified().await;
                Json(json!({
                    "authorization_code": AUTHORIZATION_CODE, "code_verifier": CODE_VERIFIER,
                })).into_response()
            }
        }))
        .route("/oauth/token", post(move |body: String| {
            let flow = Arc::clone(&flow);
            let access_token = access_token.clone();
            async move {
                let refresh_token = if body.contains(&format!("code={AUTHORIZATION_CODE}"))
                    && body.contains(&format!("code_verifier={CODE_VERIFIER}"))
                {
                    flow.exchanging.notify_one();
                    flow.finish.notified().await;
                    REFRESH_TOKEN
                } else if body.contains(&format!("refresh_token={REFRESH_TOKEN}")) {
                    ROTATED_TOKEN
                } else {
                    return StatusCode::BAD_REQUEST.into_response();
                };
                Json(json!({
                    "access_token": access_token, "refresh_token": refresh_token, "expires_in": 3600,
                })).into_response()
            }
        }))
        .route("/models", get(|| async { Json(json!({
            "models": [{
                "slug": "gpt-fixture", "display_name": "Fixture", "visibility": "list",
                "supported_reasoning_levels": [{"effort": "high"}],
            }],
        })) }))
        .route("/wham/usage", get(|| async { Json(json!({
            "plan_type": "pro",
            "rate_limit": {"allowed": true, "primary_window": {
                "used_percent": 14, "limit_window_seconds": 18_000, "reset_at": 1_893_456_000,
            }},
        })) }));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    Ok((origin, server))
}

#[tokio::test]
async fn signs_in_polls_refreshes_revokes_and_retries() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let name = format!("admin-sub-{}", Uuid::now_v7());
    let account_path = format!("{PATH}/{name}");
    let login_path = format!("{account_path}/login");
    let id = create_account(&router, &fixture.pool, &name).await?;
    let login = call(&router, authorized(Request::post(&login_path)), None).await?;
    assert_eq!(login.status, StatusCode::CREATED);
    assert_eq!(login.json["status"], "awaiting_login");
    assert!(login.json["login"].is_null());

    let access = access_token();
    let flow = Arc::new(DeviceFlow::default());
    let (origin, server) = stub(Arc::clone(&flow), access.clone()).await?;
    let key = Arc::new(SubscriptionKey::parse(&format!(
        "test:{}",
        Uuid::new_v4().simple().to_string().repeat(2),
    ))?);
    let keeper = Arc::new(SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&origin)?,
        ChatGptBackend::with_backend(&origin)?,
    ));
    let sign_in = tokio::spawn({
        let keeper = Arc::clone(&keeper);
        async move { keeper.tick(Some(id), &CancellationToken::new()).await }
    });

    timeout(crate::DB_TIMEOUT, flow.polling.notified()).await?;
    let live = list_account(&router, &name).await?;
    let expires_at = live["login"]["expiresAt"].as_str().unwrap();
    assert!(DateTime::parse_from_rfc3339(expires_at)? > Utc::now());
    assert_eq!(
        live["login"],
        json!({
            "kind": "deviceCode",
            "userCode": USER_CODE, "verificationUrl": format!("{origin}/codex/device"),
            "expiresAt": expires_at,
        })
    );
    no_token_material(&live, &access);
    let live_login = call(&router, authorized(Request::post(&login_path)), None).await?;
    assert_eq!(live_login.headers["cache-control"], "no-store");
    assert_eq!(live_login.json, live);

    flow.approve.notify_one();
    timeout(crate::DB_TIMEOUT, flow.exchanging.notified()).await?;
    let consumed = list_account(&router, &name).await?;
    assert_eq!(consumed["status"], "awaiting_login");
    assert!(consumed["login"].is_null());
    assert!(!consumed.to_string().contains(USER_CODE));

    flow.finish.notify_one();
    assert!(timeout(crate::DB_TIMEOUT, sign_in).await???);
    let active = list_account(&router, &name).await?;
    assert_eq!(active["status"], "active");
    assert_eq!(active["planType"], "pro");
    assert!(active["login"].is_null() && active["refreshedAt"].is_null());
    assert!(keeper.tick(Some(id), &CancellationToken::new()).await?);
    let refreshed = list_account(&router, &name).await?;
    no_token_material(&refreshed, &access);
    assert_refreshed_metadata(&refreshed)?;
    assert_eq!(
        call(&router, authorized(Request::post(&login_path)), None)
            .await?
            .json,
        refreshed
    );
    let stored = read_sealed(&fixture.pool, id).await?;
    let reads_expected_access = key.read_access(&name, &stored)?.access_token == access;
    assert!(
        reads_expected_access,
        "worker could not recover the access token"
    );
    let opened = key.open(&name, &stored.sealed_auth)?;
    let signed_in: Value = serde_json::from_slice(&opened)?;
    let has_rotated_token = signed_in["tokens"]["refresh_token"] == ROTATED_TOKEN;
    assert!(
        has_rotated_token,
        "worker did not persist the rotated refresh token"
    );

    for _ in 0..2 {
        let revoked = call(&router, authorized(Request::delete(&account_path)), None).await?;
        assert_eq!(revoked.status, StatusCode::NO_CONTENT);
    }
    let cleared: bool = query_scalar(
        "SELECT status = 'revoked' AND sealed_auth IS NULL AND access_expires_at IS NULL
                AND login_user_code IS NULL AND keeper_lease IS NULL
         FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(cleared);
    let retry = call(&router, authorized(Request::post(&login_path)), None).await?;
    assert_eq!(retry.status, StatusCode::CREATED);
    assert_eq!(retry.json["status"], "awaiting_login");
    assert_eq!(retry.json["models"], refreshed["models"]);
    assert_eq!(retry.json["rateLimits"], refreshed["rateLimits"]);
    no_token_material(&retry.json, &access);
    server.abort();
    Ok(())
}

fn assert_refreshed_metadata(refreshed: &Value) -> TestResult {
    let checked_at = refreshed["rateLimits"]["checkedAt"]
        .as_str()
        .ok_or("expected checkedAt")?;
    assert!(DateTime::parse_from_rfc3339(checked_at).is_ok());
    assert_eq!(
        refreshed["rateLimits"],
        json!({
            "primary": {"usedPercent": 14, "windowMinutes": 300, "resetsAt": "2030-01-01T00:00:00.000Z"},
            "secondary": null, "ordinaryUsageAllowed": true, "checkedAt": checked_at,
        })
    );
    assert_eq!(
        refreshed["models"],
        json!([{
            "id": "gpt-fixture", "displayName": "Fixture", "efforts": ["high"], "quota": null,
            "capabilities":{"thinkingSupported":true,"thinkingMode":"level","reasoningEfforts":["high"]},
        }])
    );
    Ok(())
}

async fn read_sealed(pool: &PgPool, id: Uuid) -> TestResult<SealedSignIn> {
    let (sealed_auth, access_expires_at) =
        query_as("SELECT sealed_auth, access_expires_at FROM subscription_account WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await?;
    Ok(SealedSignIn {
        sealed_auth,
        access_expires_at,
    })
}

#[tokio::test]
async fn expired_login_is_hidden_and_revoke_retry_invalidates_the_old_lease() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let name = format!("admin-sub-{}", Uuid::now_v7());
    let account_path = format!("{PATH}/{name}");
    let login_path = format!("{account_path}/login");
    let id = create_account(&router, &fixture.pool, &name).await?;
    let Some(SubscriptionChore::Login(old)) =
        claim_subscription_chore(&fixture.pool, Some(id)).await?
    else {
        panic!("expected a login lease");
    };
    assert!(
        record_subscription_login_code(
            &fixture.pool,
            &old,
            USER_CODE,
            "https://login.example/device",
            Utc::now() - chrono::Duration::seconds(5),
        )
        .await?
    );
    for account in [
        list_account(&router, &name).await?,
        call(&router, authorized(Request::post(&login_path)), None)
            .await?
            .json,
    ] {
        assert!(account["login"].is_null());
        assert!(!account.to_string().contains(USER_CODE));
    }

    assert_eq!(
        call(&router, authorized(Request::delete(&account_path)), None)
            .await?
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        call(&router, authorized(Request::post(&login_path)), None)
            .await?
            .status,
        StatusCode::CREATED
    );
    let Some(SubscriptionChore::Login(current)) =
        claim_subscription_chore(&fixture.pool, Some(id)).await?
    else {
        panic!("expected a new login lease");
    };
    assert_ne!(old.token, current.token);
    let stale_write = SignInUpdate {
        sealed_auth: DEVICE_ID.as_bytes(),
        expires_at: Utc::now(),
        account_id: ACCOUNT_ID,
        plan_type: None,
    };
    complete_subscription_login(&fixture.pool, &old, stale_write).await?;
    release_subscription_chore(&fixture.pool, &old).await?;
    let row: (String, Option<Vec<u8>>, Uuid) = query_as(
        "SELECT status, sealed_auth, keeper_lease FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(row, ("awaiting_login".into(), None, current.token));
    release_subscription_chore(&fixture.pool, &current).await?;

    query(
        "UPDATE subscription_account SET status = 'expired', rate_limits = $2, models = $3
         WHERE id = $1",
    )
    .bind(id)
    .bind(json!({"privateValue": REFRESH_TOKEN}))
    .bind(json!([{"id": "", "displayName": REFRESH_TOKEN, "efforts": []}]))
    .execute(&fixture.pool)
    .await?;
    let expired = list_account(&router, &name).await?;
    assert_eq!(expired["status"], "expired");
    assert!(expired["rateLimits"].is_null());
    assert_eq!(expired["models"], json!([]));
    no_token_material(&expired, "unused-access-token");
    let retry = call(&router, authorized(Request::post(&login_path)), None).await?;
    assert_eq!(retry.status, StatusCode::CREATED);
    assert_eq!(retry.json["status"], "awaiting_login");
    Ok(())
}

#[tokio::test]
async fn uses_the_admin_guard_and_error_contract() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let name = format!("admin-sub-{}", Uuid::now_v7());
    let account_path = format!("{PATH}/{name}");
    let login_path = format!("{PATH}/{name}/login");
    let callback_path = format!("{login_path}/callback");
    let refresh_path = format!("{account_path}/refresh");
    for (method, path) in [
        ("GET", PATH),
        ("POST", PATH),
        ("POST", &login_path),
        ("POST", &callback_path),
        ("POST", &refresh_path),
        ("DELETE", &account_path),
    ] {
        let reply = call(&router, fixture.request(method, path), None).await?;
        reply.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            ADMIN_UNAUTHENTICATED,
        );
    }
    let missing = call(&router, authorized(Request::post(&login_path)), None).await?;
    missing.assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The subscription account was not found.",
    );
    assert_eq!(
        call(
            &router,
            authorized(Request::delete(format!("{PATH}/{name}"))),
            None
        )
        .await?
        .status,
        StatusCode::NO_CONTENT
    );

    create_account(&router, &fixture.pool, &name).await?;
    let duplicate = call(
        &router,
        authorized(Request::post(PATH)),
        Some(json!({"name": name, "provider": "chatgpt"})),
    )
    .await?;
    duplicate.assert_error(
        StatusCode::CONFLICT,
        "conflict",
        "A subscription account with this name exists.",
    );
    let claude = call(
        &router,
        authorized(Request::post(PATH)),
        Some(json!({"name": format!("claude-{}", Uuid::now_v7()), "provider": "claude"})),
    )
    .await?;
    assert_eq!(claude.status, StatusCode::CREATED);
    let legacy = call(
        &router,
        authorized(Request::post(PATH)),
        Some(json!({"name": format!("legacy-{}", Uuid::now_v7())})),
    )
    .await?;
    assert_eq!(legacy.status, StatusCode::CREATED);
    assert_eq!(legacy.json["provider"], "chatgpt");
    let unknown = call(
        &router,
        authorized(Request::post(PATH)),
        Some(json!({
            "name": name, "provider": "chatgpt", REFRESH_TOKEN: REFRESH_TOKEN,
        })),
    )
    .await?;
    unknown.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: request.",
    );
    let invalid = call(
        &router,
        authorized(Request::post(PATH)),
        Some(json!({"name": {"value": REFRESH_TOKEN}, "provider": "chatgpt"})),
    )
    .await?;
    invalid.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: name.",
    );
    Ok(())
}

#[tokio::test]
async fn accepts_only_one_callback_for_the_named_unexpired_paste_login() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let name = format!("paste-{}", Uuid::now_v7());
    let path = format!("{PATH}/{name}/login/callback");
    let created = call(
        &router,
        authorized(Request::post(PATH)),
        Some(json!({
            "name": name, "provider": "antigravity",
        })),
    )
    .await?;
    assert_eq!(created.status, StatusCode::CREATED);
    let id: Uuid = query_scalar("SELECT id FROM subscription_account WHERE name = $1")
        .bind(&name)
        .fetch_one(&fixture.pool)
        .await?;
    let Some(SubscriptionChore::Login(lease)) =
        claim_subscription_chore(&fixture.pool, Some(id)).await?
    else {
        return Err("expected keeper lease".into());
    };
    patina_store::subscriptions::record_paste_login(
        &fixture.pool,
        &lease,
        "https://example.invalid/fake-authorize",
        Utc::now() + chrono::TimeDelta::seconds(30),
        b"fake-sealed-verifier",
    )
    .await?;
    let payload = json!({"callback": "http://localhost:51121/oauth-callback?code=fake-code&state=fake-state"});
    let wrong = format!("{PATH}/wrong-{name}/login/callback");
    let missing = call(
        &router,
        authorized(Request::post(&wrong)),
        Some(payload.clone()),
    )
    .await?;
    missing.assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The subscription account was not found.",
    );
    let accepted = call(
        &router,
        authorized(Request::post(&path)),
        Some(payload.clone()),
    )
    .await?;
    assert_eq!(accepted.status, StatusCode::NO_CONTENT);
    assert_eq!(accepted.headers["cache-control"], "no-store");
    let kept_open: bool = query_scalar(
        "SELECT login_expires_at > clock_timestamp() + interval '4 minutes'
           FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(
        kept_open,
        "a callback pasted near expiry keeps the login open for the worker"
    );

    let public = list_account(&router, &name).await?;
    assert_eq!(public["login"]["kind"], "paste");
    assert!(public["login"]["userCode"].is_null());
    for private in [
        "fake-sealed-verifier",
        "fake-code",
        "fake-state",
        "loginCallback",
        "loginSealedPending",
    ] {
        assert!(!public.to_string().contains(private));
    }

    let duplicate = call(
        &router,
        authorized(Request::post(&path)),
        Some(payload.clone()),
    )
    .await?;
    duplicate.assert_error(
        StatusCode::CONFLICT,
        "conflict",
        "The subscription account is not waiting for a pasted sign-in, or one was already sent and is being completed.",
    );
    query("UPDATE subscription_account SET login_callback = NULL, login_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1")
        .bind(id).execute(&fixture.pool).await?;
    let expired = call(&router, authorized(Request::post(&path)), Some(payload)).await?;
    expired.assert_error(
        StatusCode::CONFLICT,
        "conflict",
        "The subscription login expired.",
    );
    Ok(())
}

#[tokio::test]
async fn reads_a_sealed_account_with_the_worker_decoder() -> TestResult {
    let fixture = Fixture::new().await?;
    let mut tx = fixture.pool.begin().await?;
    let key = SubscriptionKey::parse(&format!("fixture:{}", "23".repeat(32)))?;
    let sealed = key.seal("fixture-account", br#"{"tokens":{"access_token":"synthetic-access","refresh_token":"synthetic-refresh","account_id":"fixture-account"},"last_refresh":"2026-01-01T00:00:00Z"}"#)?;
    let id: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider, status, sealed_auth, access_expires_at)
         VALUES ('fixture-account', 'chatgpt', 'active', $1, clock_timestamp() + interval '1 hour')
         RETURNING id",
    )
    .bind(sealed)
    .fetch_one(&mut *tx)
    .await?;
    let (name, sealed_auth, access_expires_at): (String, Vec<u8>, _) = query_as(
        "SELECT name, sealed_auth, access_expires_at FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    let access = key.read_access(
        &name,
        &SealedSignIn {
            sealed_auth,
            access_expires_at,
        },
    )?;
    let reads_sealed_access = access.access_token == "synthetic-access";
    assert!(
        reads_sealed_access,
        "worker could not recover the sealed access token"
    );
    assert_eq!(access.account_id, "fixture-account");
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn refresh_requests_are_queued_only_for_active_accounts() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let name = format!("refresh-{}", Uuid::now_v7());
    let refresh_path = format!("{PATH}/{name}/refresh");
    call(&router, authorized(Request::post(&refresh_path)), None)
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The subscription account was not found.",
        );
    let id = create_account(&router, &fixture.pool, &name).await?;
    call(&router, authorized(Request::post(&refresh_path)), None)
        .await?
        .assert_error(
            StatusCode::CONFLICT,
            "conflict",
            "The subscription account is not active.",
        );
    query("UPDATE subscription_account SET status = 'active', sealed_auth = 'sealed'::bytea WHERE id = $1")
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    for _ in 0..2 {
        let queued = call(&router, authorized(Request::post(&refresh_path)), None).await?;
        assert_eq!(queued.status, StatusCode::NO_CONTENT);
        assert_eq!(queued.headers["cache-control"], "no-store");
    }
    assert_eq!(
        list_account(&router, &name).await?["refreshRequested"],
        true
    );
    Ok(())
}

#[tokio::test]
async fn admin_mcp_subscription_status_excludes_active_login_while_panel_keeps_it() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = super::admin_mcp::router(&fixture);
    let name = format!("mcp-sub-{}", Uuid::now_v7());
    let id = create_account(&router, &fixture.pool, &name).await?;
    let Some(SubscriptionChore::Login(lease)) =
        claim_subscription_chore(&fixture.pool, Some(id)).await?
    else {
        panic!("expected a login lease");
    };
    assert!(
        record_subscription_login_code(
            &fixture.pool,
            &lease,
            USER_CODE,
            "https://login.example/device",
            Utc::now() + chrono::Duration::minutes(10),
        )
        .await?
    );
    let mut panel = list_account(&router, &name).await?;
    let login = panel.as_object_mut().unwrap().remove("login").unwrap();
    assert_eq!(login["userCode"], USER_CODE);
    let status = call(
        &router,
        super::admin_mcp::mcp(Request::get("/admin/v1/subscription-statuses")),
        None,
    )
    .await?;
    assert_eq!(status.status, StatusCode::OK);
    assert!(status.json["accounts"].as_array().unwrap().contains(&panel));
    assert!(!status.json.to_string().contains(USER_CODE));
    Ok(())
}
