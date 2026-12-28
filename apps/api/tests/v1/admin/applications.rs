mod keys;
mod ledger;
mod limits;
mod mcp;
mod publication;
mod settings;

use std::time::Duration;

use axum::{
    Router,
    http::{Request, StatusCode, request::Builder},
};
use patina_api::router_with_admin;
use patina_contracts::ApplicationId;
use serde_json::{Value, json};
use sqlx::{query_scalar, types::Uuid};

use super::{ADMIN_KEY, ADMIN_PATH, Fixture, TestResult, call};

fn admin(fixture: &Fixture) -> Router {
    router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    )
}

fn request(method: &str, path: &str) -> Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {ADMIN_KEY}"))
}
