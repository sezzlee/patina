use std::time::Duration;

use axum::{
    Router,
    http::{Request, StatusCode, request::Builder},
};
use patina_api::{AdminKeys, router_with_admin, router_with_live_board};
use serde_json::json;

use super::{ADMIN_KEY, ADMIN_PATH, Fixture, TestResult, call};

const MCP_KEY: &str = "separate-operator-key-for-local-tests";

pub(super) fn router(fixture: &Fixture) -> Router {
    router_with_live_board(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(AdminKeys {
            panel: ADMIN_KEY,
            mcp: Some(MCP_KEY),
        }),
        None,
        None,
        patina_store::notifications::RunWakeups::default(),
        patina_api::LiveBoardHub::default(),
    )
}

pub(super) fn mcp(request: Builder) -> Builder {
    request.header("authorization", format!("Bearer {MCP_KEY}"))
}

#[tokio::test]
async fn admin_mcp_refuses_secrets_content_deletes_and_unlisted_operations_before_handlers()
-> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let id = fixture.app;
    for (method, path) in [
        (
            "GET",
            format!("/applications/{id}/gateway/catalog").as_str(),
        ),
        ("PUT", &format!("/applications/{id}/gateway/catalog")),
        ("POST", "/applications"),
        ("POST", &format!("/applications/{id}/keys")),
        ("POST", &format!("/applications/{id}/catalog/{id}/rollback")),
        (
            "POST",
            &format!("/applications/{id}/executions/{id}/plans/{id}/publication"),
        ),
        (
            "GET",
            &format!("/applications/{id}/executions/{id}/plans/{id}/publications/{id}"),
        ),
        ("POST", &format!("/applications/{id}/keys/{id}/revoke")),
        ("DELETE", &format!("/applications/{id}/profiles/unused")),
        ("PUT", &format!("/applications/{id}/mcp-servers/{id}/oauth")),
        ("GET", "/problems"),
        ("GET", "/provider-keys"),
        ("POST", "/provider-keys"),
        ("PUT", "/provider-keys/example/secret"),
        ("PUT", "/provider-keys/example/context-windows"),
        ("DELETE", "/provider-keys/example"),
        ("GET", "/subscriptions"),
        ("POST", "/subscriptions"),
        ("POST", "/subscriptions/example/login"),
        ("POST", "/subscriptions/example/login/callback"),
        ("GET", &format!("/runs/{id}")),
        ("GET", &format!("/runs/{id}/events")),
        ("GET", &format!("/runs/{id}/events/page")),
        ("POST", "/costs/prices"),
        ("GET", "/unknown"),
    ] {
        let request = mcp(Request::builder()
            .method(method)
            .uri(format!("/admin/v1{path}")));
        let reply = call(&router, request, None).await?;
        reply.assert_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "The operator MCP key cannot perform this operation.",
        );
    }
    Ok(())
}

#[tokio::test]
async fn admin_mcp_grants_and_revokes_profile_access_without_delete_and_can_be_disabled()
-> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let application = format!("{ADMIN_PATH}/{}", fixture.app);
    let access = format!("{application}/profiles/{}", fixture.profile);
    for (request, granted) in [
        (Request::post(format!("{access}/revoke")), false),
        (Request::put(&access), true),
    ] {
        let write = call(&router, mcp(request), None).await?;
        assert_eq!(write.status, StatusCode::NO_CONTENT);
        let read = call(&router, mcp(Request::get(&application)), None).await?;
        assert_eq!(read.status, StatusCode::OK);
        assert_eq!(
            read.json["profileIds"]
                .as_array()
                .unwrap()
                .contains(&json!(fixture.profile)),
            granted
        );
    }
    let disabled = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    assert_eq!(
        call(&disabled, mcp(Request::get(&application)), None)
            .await?
            .status,
        StatusCode::UNAUTHORIZED
    );
    Ok(())
}

#[tokio::test]
async fn admin_mcp_hides_gateway_on_reads_and_budget_updates_and_refuses_gateway_writes()
-> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let path = format!("{ADMIN_PATH}/{}", fixture.app);
    let gateway = json!({"name":"example","url":"https://example.org/gateway"});
    let panel = Request::patch(&path).header("authorization", format!("Bearer {ADMIN_KEY}"));
    let reply = call(&router, panel, Some(json!({"toolGateway":gateway}))).await?;
    assert_eq!(reply.json["toolGateway"], gateway);
    let read = call(&router, mcp(Request::get(&path)), None).await?;
    assert_eq!(read.json["toolGateway"], json!(null));
    let write = call(
        &router,
        mcp(Request::patch(&path)),
        Some(json!({"monthlyBudgetUsd":"25"})),
    )
    .await?;
    assert_eq!(write.status, StatusCode::OK);
    assert_eq!(write.json["toolGateway"], json!(null));
    let refused = call(
        &router,
        mcp(Request::patch(&path)),
        Some(json!({"toolGateway":null})),
    )
    .await?;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    let panel = Request::get(&path).header("authorization", format!("Bearer {ADMIN_KEY}"));
    let detail = call(&router, panel, None).await?;
    assert_eq!(detail.json["toolGateway"], gateway);
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Walk the auth-mode, secret-header and probe routes on one server"
)]
async fn admin_mcp_auth_modes_secret_headers_and_probe_routes() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let base = format!("{ADMIN_PATH}/{}/mcp-servers", fixture.app);
    let panel = |builder: Builder| builder.header("authorization", format!("Bearer {ADMIN_KEY}"));

    // Operator MCP key cannot call probe or secret-headers routes (PANEL_ONLY).
    let mcp_probe = call(
        &router,
        mcp(Request::post(format!("{base}/probe"))),
        Some(json!({"url": "https://mcp.example.com/mcp"})),
    )
    .await?;
    assert_eq!(mcp_probe.status, StatusCode::FORBIDDEN);

    let mcp_put_headers = call(
        &router,
        mcp(Request::put(format!(
            "{base}/{}/secret-headers",
            fixture.app
        ))),
        Some(json!({"headers": [{"name": "X-API-Key", "value": "secret"}]})),
    )
    .await?;
    assert_eq!(mcp_put_headers.status, StatusCode::FORBIDDEN);

    // Panel probe rejects private/non-HTTPS addresses immediately with validation error.
    for bad_url in [
        "http://mcp.example.com/mcp",
        "https://127.0.0.1/mcp",
        "https://10.0.0.1/mcp",
    ] {
        let reply = call(
            &router,
            panel(Request::post(format!("{base}/probe"))),
            Some(json!({"url": bad_url})),
        )
        .await?;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "url {bad_url}");
    }

    // Creating a server with unconfigured application_secret returns 409 Conflict.
    let conflict = call(
        &router,
        panel(Request::post(&base)),
        Some(json!({
            "name": "docs",
            "url": "https://mcp.example.com/mcp",
            "authModes": ["application_secret"],
        })),
    )
    .await?;
    assert_eq!(conflict.status, StatusCode::CONFLICT);

    // Creating with authModes: ["none"] succeeds.
    let created = call(
        &router,
        panel(Request::post(&base)),
        Some(json!({
            "name": "docs",
            "url": "https://mcp.example.com/mcp",
            "authModes": ["none"],
        })),
    )
    .await?;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.json["authModes"], json!(["none"]));
    assert_eq!(created.json["secretHeadersConfigured"], json!(false));
    let server_id = created.json["id"].as_str().ok_or("missing server id")?;

    for modes in [json!([]), json!(["none", "none"])] {
        let invalid = call(
            &router,
            panel(Request::patch(format!("{base}/{server_id}"))),
            Some(json!({"authModes": modes})),
        )
        .await?;
        assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
    }

    // Refused header name returns 400 validation error.
    let refused = call(
        &router,
        panel(Request::put(format!("{base}/{server_id}/secret-headers"))),
        Some(json!({"headers": [{"name": "X-Patina-Signature", "value": "spoof"}]})),
    )
    .await?;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);

    // Storing secret headers succeeds, returns only names (never values), and enables application_secret.
    let put = call(
        &router,
        panel(Request::put(format!("{base}/{server_id}/secret-headers"))),
        Some(json!({
            "headers": [
                {"name": "X-API-Key", "value": "super-secret-value-xyz"},
                {"name": "Authorization", "value": "Bearer token-abc"}
            ]
        })),
    )
    .await?;
    assert_eq!(put.status, StatusCode::OK);
    assert_eq!(put.json["configured"], json!(true));
    assert_eq!(
        put.json["headerNames"],
        json!(["Authorization", "X-API-Key"])
    );
    assert!(!put.json.to_string().contains("super-secret-value-xyz"));
    assert!(!put.json.to_string().contains("token-abc"));

    let fetched = call(
        &router,
        panel(Request::get(format!("{base}/{server_id}"))),
        None,
    )
    .await?;
    assert_eq!(fetched.status, StatusCode::OK);
    assert_eq!(fetched.json["secretHeadersConfigured"], json!(true));
    assert_eq!(
        fetched.json["secretHeaderNames"],
        json!(["Authorization", "X-API-Key"])
    );
    assert!(!fetched.json.to_string().contains("super-secret-value-xyz"));

    let replaced = call(
        &router,
        panel(Request::put(format!("{base}/{server_id}/secret-headers"))),
        Some(json!({"headers": [{"name": "X-Replacement", "value": "replacement-value"}]})),
    )
    .await?;
    assert_eq!(replaced.status, StatusCode::OK);
    let after = call(
        &router,
        panel(Request::get(format!("{base}/{server_id}"))),
        None,
    )
    .await?;
    assert_eq!(after.json["secretHeaderNames"], json!(["X-Replacement"]));
    assert!(!after.json.to_string().contains("replacement-value"));

    // Removing application_secret via PATCH deletes the stored headers.
    let patched = call(
        &router,
        panel(Request::patch(format!("{base}/{server_id}"))),
        Some(json!({"authModes": ["none"]})),
    )
    .await?;
    assert_eq!(patched.status, StatusCode::OK);
    assert_eq!(patched.json["secretHeadersConfigured"], json!(false));
    assert_eq!(patched.json["secretHeaderNames"], json!([]));

    Ok(())
}
