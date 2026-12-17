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
        ("POST", "/applications"),
        ("POST", &format!("/applications/{id}/keys")),
        ("POST", &format!("/applications/{id}/keys/{id}/revoke")),
        ("DELETE", &format!("/applications/{id}/profiles/unused")),
        ("PUT", &format!("/applications/{id}/mcp-servers/{id}/oauth")),
        ("GET", "/provider-keys"),
        ("POST", "/provider-keys"),
        ("PUT", "/provider-keys/example/secret"),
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
