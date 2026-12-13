use std::time::Duration;

use axum::http::StatusCode;
use chrono::{TimeDelta, Utc};
use patina_contracts::ApplicationId;
use patina_store::workflows::advance_due_workflows;
use serde_json::{Value, json};
use sqlx::query;

use super::{Fixture, Reply, TestResult, application, call};

const ROOT: &str = "/v1/workflows";
const LOOKUP: &str = "/v1/workflows/by-idempotency-key";

fn definition(fixture: &Fixture) -> Value {
    json!({"definition":{"version":1,"root":{"kind":"agent","id":"review","profileId":fixture.profile,"prompt":["Read"]}},
           "limits":{"maxInvocations":1,"maxParallel":1},"deadlineAt":(Utc::now()+TimeDelta::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)})
}

async fn submit(fixture: &Fixture, body: Value) -> TestResult<Reply> {
    call(
        &fixture.router,
        fixture
            .request("POST", ROOT)
            .header("idempotency-key", "review"),
        Some(body),
    )
    .await
}

#[tokio::test]
async fn workflow_approval_validates_decision_before_lookup() -> TestResult {
    let fixture = Fixture::new().await?;
    let workflow = submit(&fixture, definition(&fixture)).await?;
    let path = format!(
        "{ROOT}/{}/approvals/{}",
        workflow.id("id"),
        uuid::Uuid::now_v7()
    );
    for (decision, expected) in [
        ("unknown", StatusCode::BAD_REQUEST),
        ("approve", StatusCode::NOT_FOUND),
    ] {
        let reply = call(
            &fixture.router,
            fixture.request("POST", &path),
            Some(json!({"decision":decision})),
        )
        .await?;
        assert_eq!(reply.status, expected);
        assert_eq!(reply.headers["cache-control"], "no-store");
    }
    Ok(())
}

#[tokio::test]
async fn workflow_lifecycle_replays_pages_cancels_and_deletes() -> TestResult {
    let fixture = Fixture::new().await?;
    let mut body = definition(&fixture);
    let accepted = submit(&fixture, body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(accepted.headers["cache-control"], "no-store");
    let path = format!("{ROOT}/{}", accepted.id("id"));
    let replay = submit(&fixture, body.clone()).await?;
    assert_eq!(replay.status, StatusCode::ACCEPTED);
    assert_eq!(replay.json, accepted.json);
    body["input"] = json!("changed");
    let conflict = submit(&fixture, body).await?;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(conflict.json["code"], "idempotency_conflict");
    let request = |method, uri: &str| {
        call(
            &fixture.router,
            fixture
                .request(method, uri)
                .header("idempotency-key", "review"),
            None,
        )
    };
    for uri in [&path, LOOKUP] {
        let snapshot = request("GET", uri).await?;
        assert_eq!(snapshot.status, StatusCode::OK);
        assert_eq!(snapshot.headers["cache-control"], "no-store");
        assert_eq!(snapshot.json, accepted.json);
    }
    let running = request("DELETE", &path).await?;
    assert_eq!(running.status, StatusCode::CONFLICT);
    assert_eq!(running.json["code"], "conflict");
    let tick = || {
        advance_due_workflows(
            &fixture.pool,
            Some(ApplicationId(fixture.app)),
            Utc::now() + TimeDelta::seconds(1),
            1,
            Duration::from_secs(1),
        )
    };
    assert_eq!(tick().await?, 1);
    let invocations = request("GET", &format!("{path}/invocations?after=0&limit=1")).await?;
    assert_eq!(invocations.status, StatusCode::OK);
    assert_eq!(
        invocations.json["invocations"][0]["profileId"],
        fixture.profile
    );
    let cancel = request("POST", &format!("{path}/cancel")).await?;
    assert_eq!(cancel.status, StatusCode::OK);
    assert_eq!(cancel.json["status"], "running");
    assert_eq!(tick().await?, 1);
    let done = request("GET", &path).await?;
    assert_eq!(done.json["status"], "cancelled");
    let events = request("GET", &format!("{path}/events?after=1&limit=1")).await?;
    assert_eq!(events.status, StatusCode::OK);
    assert_eq!(events.json["events"].as_array().map(Vec::len), Some(1));
    assert_eq!(events.json["events"][0]["seq"], 2);
    for suffix in ["events?after=-1", "invocations?limit=501"] {
        let invalid = request("GET", &format!("{path}/{suffix}")).await?;
        assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
        assert_eq!(invalid.json["code"], "invalid_request");
    }
    assert_eq!(
        request("DELETE", &path).await?.status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(request("GET", LOOKUP).await?.status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn workflow_routes_hide_other_applications_tenants_and_actors() -> TestResult {
    let fixture = Fixture::new().await?;
    let accepted = submit(&fixture, definition(&fixture)).await?;
    let path = format!("{ROOT}/{}", accepted.id("id"));
    let (_, other) = application(&fixture.pool).await?;
    for (header, value) in [
        ("authorization", format!("Bearer {other}")),
        ("patina-actor", "other".into()),
        ("patina-tenant", "other".into()),
    ] {
        for (method, uri) in [
            ("GET", LOOKUP.to_owned()),
            ("GET", path.clone()),
            ("GET", format!("{path}/events")),
            ("GET", format!("{path}/invocations")),
            ("POST", format!("{path}/cancel")),
            ("DELETE", path.clone()),
        ] {
            let mut request = fixture
                .request(method, &uri)
                .header("idempotency-key", "review");
            request
                .headers_mut()
                .ok_or("invalid request")?
                .insert(header, value.parse()?);
            let response = call(&fixture.router, request, None).await?;
            assert_eq!(
                response.status,
                StatusCode::NOT_FOUND,
                "{header} {method} {uri}"
            );
            assert_eq!(response.json["code"], "not_found");
        }
    }
    Ok(())
}

#[tokio::test]
async fn workflow_rejections_do_not_consume_the_key() -> TestResult {
    let fixture = Fixture::new().await?;
    let mut invalid = definition(&fixture);
    invalid["definition"]["root"]["prompt"] = json!([{"kind":"item","path":[]}]);
    let mut expired = definition(&fixture);
    expired["deadlineAt"] = json!("2020-01-01T00:00:00Z");
    let mut gateway = definition(&fixture);
    gateway["definition"]["root"]["gateway"] = json!(true);
    for body in [invalid, expired, gateway.clone()] {
        let rejected = submit(&fixture, body).await?;
        assert_eq!(rejected.status, StatusCode::BAD_REQUEST);
        assert_eq!(rejected.json["code"], "invalid_request");
    }
    gateway["toolGateway"] = json!({"mode":"fenced-v1","token":"gateway-fixture-only","productFence":1,"grantGeneration":1});
    let unavailable = submit(&fixture, gateway).await?;
    assert_eq!(unavailable.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(unavailable.json["code"], "unsupported_capability");
    query("UPDATE application SET workflow_credit_limit=100 WHERE id=$1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    query(
        "INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling, max_attempt_charge,
                                        input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
         VALUES ($1, $2, 1, 10, 10, 0, 0, 0, false)",
    )
    .bind(fixture.app)
    .bind(super::TENANT)
    .execute(&fixture.pool)
    .await?;
    let rejected = submit(&fixture, definition(&fixture)).await?;
    assert_eq!(rejected.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(rejected.json["code"], "allowance_exhausted");
    Ok(())
}
