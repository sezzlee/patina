mod cache;
mod fees;
mod metering;
mod pricing;
mod reported_usage;

use std::time::Duration;

use axum::{
    Router,
    http::{Request, StatusCode},
};
use chrono::{Datelike as _, Days, Utc};
use patina_api::router_with_admin;
use patina_contracts::{ApplicationId, admin::ModelCallUsage, v1::RunResult};
use patina_store::{
    execution::{FinishState, Finished, RunFence, WorkerRegistration, finish_run},
    test_support::{claim_run, finish_model_call, provider::request, seed_model_call},
};
use serde_json::{Value, json};
use sqlx::{query, query_scalar};
use uuid::Uuid;

use super::super::{Fixture, Reply, TestResult, call, prompt};
use super::{ADMIN_KEY, ADMIN_PATH};

const PRICES: &str = "/admin/v1/costs/prices";

fn router(fixture: &Fixture) -> Router {
    router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    )
}

async fn admin(
    router: &Router,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> TestResult<Reply> {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {ADMIN_KEY}"));
    let response = call(router, request, body).await?;
    assert_eq!(response.headers["cache-control"], "no-store");
    Ok(response)
}

fn prices(model: &str, effective_from: &str, output: &str) -> Value {
    json!({
        "provider": "openai", "model": model, "effectiveFrom": effective_from,
        "usdPerMillion": {
            "uncachedInput": "2", "cacheRead": "0.5", "cacheWrite": "4",
            "output": output, "reasoning": "8",
        }
    })
}

async fn claim_with_key(fixture: &Fixture) -> TestResult<(RunFence, Uuid)> {
    let name = format!("cost-{}", Uuid::now_v7());
    let key: Uuid = query_scalar(
        "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, updated_at)
         VALUES ($1, 'openai', decode('42', 'hex'), 'fixture', 'fixture', now()) RETURNING id",
    )
    .bind(&name)
    .fetch_one(&fixture.pool)
    .await?;
    query("UPDATE profile_revision SET credential_ref = $2 WHERE profile_id = $1")
        .bind(&fixture.profile)
        .bind(format!("apikey:{name}"))
        .execute(&fixture.pool)
        .await?;
    let session = fixture.new_session().await?;
    let submission = fixture
        .submit(session.id("id"), "costs", "", prompt("hello"))
        .await?;
    assert_eq!(
        submission.status,
        StatusCode::ACCEPTED,
        "{}",
        submission.json
    );
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("fixture".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let run = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        60_000,
        60_000,
    )
    .await?
    .ok_or("expected claimed run")?;
    Ok((run.fence, key))
}
