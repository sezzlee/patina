use std::time::Duration;

use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{
        Path, Query,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::{Request, StatusCode},
    routing::post,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt as _;
use uuid::Uuid;

use crate::{NoStore, error::ApiError, no_store, request_metadata, router_with_admin};

const KEY: &str = "example-admin-key-for-local-tests";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    count: u32,
}

async fn fixture(
    path: Result<Path<Uuid>, PathRejection>,
    query: Result<Query<Input>, QueryRejection>,
    body: Result<Json<Input>, JsonRejection>,
) -> Result<NoStore<Json<Value>>, ApiError> {
    let Path(id) = path?;
    let Query(query) = query?;
    let Json(body) = body?;
    Ok(no_store(Json(json!({
        "id": id,
        "queryCount": query.count,
        "bodyCount": body.count,
    }))))
}

fn router() -> Router {
    let admin = super::protect(
        Router::new().route("/{id}", post(fixture)),
        super::AdminKeys::panel(KEY),
    );
    Router::new()
        .nest("/admin/v1", admin)
        .layer(axum::middleware::from_fn(request_metadata))
}

#[tokio::test]
async fn admin_mount_protects_unknown_paths_when_enabled() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgresql://localhost/unused")
        .unwrap();
    for (key, authorization, expected) in [
        (None, None, StatusCode::NOT_FOUND),
        (Some(KEY), None, StatusCode::UNAUTHORIZED),
        (Some(KEY), Some(KEY), StatusCode::NOT_FOUND),
    ] {
        let router = router_with_admin(pool.clone(), Duration::from_millis(500), key);
        let mut request = Request::get("/admin/v1/unknown/leaf");
        if let Some(authorization) = authorization {
            request = request.header("authorization", format!("Bearer {authorization}"));
        }
        let response = router
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
    }
}

#[tokio::test]
async fn malformed_admin_inputs_use_the_contract_error() {
    let router = router();
    let id = Uuid::nil();
    for (uri, body, message) in [
        (
            "/admin/v1/invalid?count=1".to_owned(),
            r#"{"count":2}"#,
            "The request is not valid: request.",
        ),
        (
            format!("/admin/v1/{id}?count=invalid"),
            r#"{"count":2}"#,
            "The request is not valid.",
        ),
        (
            format!("/admin/v1/{id}?count=1"),
            r#"{"count":"invalid"}"#,
            "The request is not valid: count.",
        ),
        (
            format!("/admin/v1/{id}?count=1"),
            r#"{"count":"#,
            "The request is not valid.",
        ),
    ] {
        let request = Request::post(uri)
            .header("authorization", format!("Bearer {KEY}"))
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let request_id = response.headers()["x-request-id"]
            .to_str()
            .unwrap()
            .to_owned();
        assert!(Uuid::parse_str(&request_id).is_ok());
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({
                "code": "invalid_request",
                "message": message,
                "requestId": request_id,
            })
        );
    }
}

#[tokio::test]
async fn no_store_applies_to_admin_responses_that_use_it() {
    let request = Request::post(format!("/admin/v1/{}?count=1", Uuid::nil()))
        .header("authorization", format!("Bearer {KEY}"))
        .header("content-type", "application/json")
        .body(Body::from(r#"{"count":2}"#))
        .unwrap();
    let response = router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
}
