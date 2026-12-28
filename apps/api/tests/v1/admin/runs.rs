mod controls;
mod detail;
mod events;
mod listing;
mod problems;

use std::time::Duration;

use axum::{
    Router,
    http::{Request, StatusCode, request::Builder},
};
use patina_api::router_with_admin;
use patina_contracts::{ApplicationId, RunId, v1::RunResult};
use patina_store::{
    execution::{FinishState, Finished, RunFence, WorkerRegistration, finish_run},
    test_support::claim_run,
};
use serde_json::{Value, json};
use sqlx::{query, query_scalar};
use uuid::Uuid;

use super::{ADMIN_KEY, Fixture, TestResult, call};
use crate::{TENANT, prompt};

const RUNS: &str = "/admin/v1/runs";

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

pub(crate) async fn run_detail(fixture: &Fixture, id: &str) -> TestResult<Value> {
    let path = format!("{RUNS}/{id}");
    let reply = call(&admin(fixture), request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    Ok(reply.json)
}

fn cancel_path(id: Uuid) -> String {
    format!("{RUNS}/{id}/cancel")
}

async fn submit(fixture: &Fixture, session: &str, key: &str) -> TestResult<Uuid> {
    let reply = fixture
        .submit(session, key, "", prompt("private run input"))
        .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
    Ok(reply.id("runId").parse()?)
}

async fn submit_in_new_session(fixture: &Fixture) -> TestResult<Uuid> {
    let session = fixture.new_session().await?;
    submit(fixture, session.id("id"), "run").await
}

async fn list(router: &Router, app: Uuid, filters: &str) -> TestResult<Value> {
    let path = format!("{RUNS}?applicationId={app}{filters}");
    let reply = call(router, request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    Ok(reply.json)
}

async fn claim(fixture: &Fixture, id: Uuid) -> TestResult<RunFence> {
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 30_000).await?;
    let run = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        120_000,
        180_000,
    )
    .await?;
    worker.expire(&fixture.pool).await?;
    let fence = run.ok_or("run was not claimed")?.fence;
    assert_eq!(fence.run_id, RunId(id));
    Ok(fence)
}
