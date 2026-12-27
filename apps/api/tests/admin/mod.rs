mod admin_applications;
mod admin_costs;
mod admin_live;
mod admin_mcp;
mod admin_profiles;
mod admin_provider_capacity;
mod admin_provider_keys;
mod admin_runs;
mod admin_subscriptions;

use std::time::Duration;

use axum::http::{Request, StatusCode};
use patina_api::router_with_admin;
use sqlx::query;
use uuid::Uuid;

use super::{Fixture, TestResult, call};
pub(super) use admin_runs::run_detail;

const ADMIN_KEY: &str = "example-admin-key-for-local-tests";
const ADMIN_PATH: &str = "/admin/v1/applications";
const NOT_FOUND: &str = "The resource was not found.";
const ADMIN_UNAUTHENTICATED: &str = "A valid admin key is required.";

#[tokio::test]
async fn disabled_admin_prefix_returns_the_contract_not_found() -> TestResult {
    let fixture = Fixture::new().await?;
    for path in [ADMIN_PATH, "/admin/v1/unknown/leaf"] {
        let request = Request::get(path)
            .header("authorization", format!("Bearer {ADMIN_KEY}"))
            .header("x-request-id", Uuid::now_v7().to_string());
        let reply = call(&fixture.router, request, None).await?;
        reply.assert_error(StatusCode::NOT_FOUND, "not_found", NOT_FOUND);
        assert_eq!(
            Uuid::parse_str(reply.headers["x-request-id"].to_str()?)?.get_version_num(),
            4
        );
    }
    Ok(())
}

#[tokio::test]
async fn enabled_admin_prefix_requires_the_admin_key() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    for authorization in [
        None,
        Some("Bearer wrong-key".to_owned()),
        Some(format!("bearer {ADMIN_KEY}")),
        Some(format!("Bearer {ADMIN_KEY} extra")),
    ] {
        let mut request = Request::get(ADMIN_PATH);
        if let Some(authorization) = authorization {
            request = request.header("authorization", authorization);
        }
        let reply = call(&router, request, None).await?;
        reply.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            ADMIN_UNAUTHENTICATED,
        );
    }
    let request = Request::get("/admin/v1/unknown/leaf")
        .header("authorization", format!("Bearer {ADMIN_KEY}"));
    let reply = call(&router, request, None).await?;
    reply.assert_error(StatusCode::NOT_FOUND, "not_found", NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn admin_and_application_credentials_are_independent() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    let application = call(&router, fixture.request("GET", "/v1/profiles"), None).await?;
    assert_eq!(application.status, StatusCode::OK);

    let request =
        Request::get("/v1/profiles").header("authorization", format!("Bearer {ADMIN_KEY}"));
    let reply = call(&router, request, None).await?;
    reply.assert_error(
        StatusCode::UNAUTHORIZED,
        "unauthenticated",
        "A valid API key is required.",
    );

    let reply = call(&router, fixture.request("GET", ADMIN_PATH), None).await?;
    reply.assert_error(
        StatusCode::UNAUTHORIZED,
        "unauthenticated",
        ADMIN_UNAUTHENTICATED,
    );
    query("UPDATE api_key SET revoked_at = now() WHERE application_id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let reply = call(&router, fixture.request("GET", ADMIN_PATH), None).await?;
    reply.assert_error(
        StatusCode::UNAUTHORIZED,
        "unauthenticated",
        ADMIN_UNAUTHENTICATED,
    );
    Ok(())
}
