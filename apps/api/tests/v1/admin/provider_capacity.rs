use std::time::Duration;

use axum::{
    Router,
    http::{Request, StatusCode, request::Builder},
};
use chrono::{TimeZone as _, Utc};
use patina_api::router_with_admin;
use patina_contracts::{ApplicationId, v1::RunResult};
use patina_store::{
    execution::{FinishState, Finished, RunFence, WorkerRegistration, finish_run},
    provider_capacity::{CooldownReason, record_run_cooldown},
    test_support::claim_run,
};
use serde_json::{Value, json};
use sqlx::{query, query_scalar};
use tokio::time::timeout;
use uuid::Uuid;

use super::super::{Fixture, Reply, TestResult, call, prompt};
use super::{ADMIN_KEY, ADMIN_UNAUTHENTICATED};

const ROOT: &str = "/admin/v1/provider-capacity";
const SCOPES: &str = "/admin/v1/provider-capacity/scopes";
const LIVE_PERMITS: &str =
    "Shared scope membership cannot change while the credential holds live permits.";

fn router(fixture: &Fixture) -> Router {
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

async fn admin(
    router: &Router,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> TestResult<Reply> {
    let reply = call(router, request(method, path), body).await?;
    assert_eq!(reply.headers["cache-control"], "no-store");
    Ok(reply)
}

async fn create_key(fixture: &Fixture) -> TestResult<(String, Uuid)> {
    let name = format!("capacity-{}", Uuid::now_v7());
    // The missing mapping represents a key issued before default scopes were created on write.
    let id = query_scalar(
        "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, updated_at)
         VALUES ($1, 'openai', decode('42', 'hex'), 'fixture', 'fixture', now()) RETURNING id",
    )
    .bind(&name)
    .fetch_one(&fixture.pool)
    .await?;
    Ok((name, id))
}

async fn create_scope(router: &Router, ceiling: Option<i32>) -> TestResult<Uuid> {
    let reply = admin(
        router,
        "POST",
        SCOPES,
        Some(json!({"maxConcurrent": ceiling})),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.json);
    let id = Uuid::parse_str(reply.id("id"))?;
    assert_eq!(reply.json, json!({"id": id, "maxConcurrent": ceiling}));
    Ok(id)
}

async fn put(
    router: &Router,
    name: &str,
    ceiling: Option<i32>,
    shared: Option<Uuid>,
) -> TestResult<Reply> {
    admin(
        router,
        "PUT",
        &format!("{ROOT}/credentials/apikey/{name}"),
        Some(json!({"maxConcurrent": ceiling, "sharedScopeId": shared})),
    )
    .await
}

async fn list(router: &Router) -> TestResult<Value> {
    let reply = admin(router, "GET", ROOT, None).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    assert_eq!(reply.json.as_object().map(serde_json::Map::len), Some(2));
    Ok(reply.json)
}

fn credential<'a>(list: &'a Value, kind: &str, name: &str) -> &'a Value {
    list["credentials"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .find(|row| row["kind"] == kind && row["name"] == name)
        })
        .unwrap_or_else(|| panic!("missing {kind} credential {name}"))
}

fn scope(list: &Value, id: Uuid) -> &Value {
    let id = id.to_string();
    list["sharedScopes"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["id"] == id))
        .unwrap_or_else(|| panic!("missing shared scope {id}"))
}

async fn own_scope_id(fixture: &Fixture, key_id: Uuid) -> TestResult<Uuid> {
    Ok(
        query_scalar("SELECT scope_id FROM provider_credential_limit WHERE provider_key_id = $1")
            .bind(key_id)
            .fetch_one(&fixture.pool)
            .await?,
    )
}

async fn queue(fixture: &Fixture, name: &str) -> TestResult<WorkerRegistration> {
    query("UPDATE profile_revision SET credential_ref = $2 WHERE profile_id = $1")
        .bind(&fixture.profile)
        .bind(format!("apikey:{name}"))
        .execute(&fixture.pool)
        .await?;
    let session = fixture.new_session().await?;
    let reply = fixture
        .submit(session.id("id"), "capacity", "", prompt("hello"))
        .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("fixture".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    Ok(worker)
}

async fn claim(fixture: &Fixture, worker: &WorkerRegistration) -> TestResult<Option<RunFence>> {
    let run = claim_run(
        &fixture.pool,
        worker,
        Some(ApplicationId(fixture.app)),
        60_000,
        30_000,
    )
    .await?;
    worker.expire(&fixture.pool).await?;
    Ok(run.map(|run| run.fence))
}

async fn finish(fixture: &Fixture, fence: RunFence) -> TestResult {
    let result = RunResult::Text {
        text: "done".into(),
        citations: Vec::new(),
    };
    assert_eq!(
        finish_run(&fixture.pool, fence, Finished::Succeeded(result)).await?,
        FinishState::Finished
    );
    Ok(())
}

#[tokio::test]
async fn capacity_golden_and_ceiling_and_membership_lifecycle() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let (name, key_id) = create_key(&fixture).await?;
    let subscription = format!("capacity-{}", Uuid::now_v7());
    assert_eq!(
        admin(
            &router,
            "POST",
            "/admin/v1/subscriptions",
            Some(json!({"name": subscription, "provider": "chatgpt"}))
        )
        .await?
        .status,
        StatusCode::CREATED
    );
    assert_eq!(
        credential(&list(&router).await?, "apikey", &name),
        &json!({
            "kind": "apikey", "name": name, "scopeId": null, "maxConcurrent": null,
            "livePermits": 0, "cooldown": null, "sharedScopeId": null, "effectiveCooldown": null, "creditExhausted": false
        })
    );

    let shared = create_scope(&router, None).await?;
    assert_eq!(scope(&list(&router).await?, shared)["members"], json!([]));
    let updated = admin(
        &router,
        "PATCH",
        &format!("{SCOPES}/{shared}"),
        Some(json!({"maxConcurrent": 2})),
    )
    .await?;
    assert_eq!(updated.status, StatusCode::OK);
    assert_eq!(updated.json, json!({"id": shared, "maxConcurrent": 2}));

    assert_eq!(
        put(&router, &name, Some(4), Some(shared)).await?.status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        admin(
            &router,
            "PUT",
            &format!("{ROOT}/credentials/chatgpt/{subscription}"),
            Some(json!({"maxConcurrent": 0, "sharedScopeId": shared})),
        )
        .await?
        .status,
        StatusCode::NO_CONTENT
    );
    let own = own_scope_id(&fixture, key_id).await?;
    let snapshot = list(&router).await?;
    assert_eq!(
        credential(&snapshot, "apikey", &name),
        &json!({
            "kind": "apikey", "name": name, "scopeId": own, "maxConcurrent": 4, "livePermits": 0,
            "cooldown": null, "sharedScopeId": shared, "effectiveCooldown": null, "creditExhausted": false
        })
    );
    let account = credential(&snapshot, "chatgpt", &subscription);
    assert_eq!(
        account,
        &json!({
            "kind": "chatgpt", "name": subscription, "scopeId": Uuid::parse_str(account["scopeId"].as_str().unwrap())?,
            "maxConcurrent": 0, "livePermits": 0, "cooldown": null, "sharedScopeId": shared,
            "effectiveCooldown": null, "creditExhausted": false
        })
    );
    assert_eq!(
        scope(&snapshot, shared),
        &json!({
            "id": shared, "maxConcurrent": 2, "livePermits": 0, "cooldown": null,
            "members": [{"kind": "apikey", "name": name}, {"kind": "chatgpt", "name": subscription}]
        })
    );
    assert_eq!(
        put(&router, &name, None, None).await?.status,
        StatusCode::NO_CONTENT
    );
    let cleared = admin(
        &router,
        "PATCH",
        &format!("{SCOPES}/{shared}"),
        Some(json!({"maxConcurrent": null})),
    )
    .await?;
    assert_eq!(cleared.json, json!({"id": shared, "maxConcurrent": null}));
    let snapshot = list(&router).await?;
    let row = credential(&snapshot, "apikey", &name);
    assert_eq!(row["maxConcurrent"], Value::Null);
    assert_eq!(row["sharedScopeId"], Value::Null);
    assert_eq!(
        scope(&snapshot, shared)["members"],
        json!([{"kind": "chatgpt", "name": subscription}])
    );
    Ok(())
}

#[tokio::test]
async fn live_permits_block_membership_edits_but_allow_ceiling_decreases() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let (name, key_id) = create_key(&fixture).await?;
    let shared = create_scope(&router, Some(8)).await?;
    assert_eq!(
        put(&router, &name, Some(1), Some(shared)).await?.status,
        StatusCode::NO_CONTENT
    );
    let worker = queue(&fixture, &name).await?;
    let fence = claim(&fixture, &worker)
        .await?
        .ok_or("run was not claimed")?;

    let until = Utc.timestamp_opt(4_102_444_800, 0).unwrap();
    record_run_cooldown(&fixture.pool, fence, until, CooldownReason::RateLimited).await?;
    let own = own_scope_id(&fixture, key_id).await?;
    query("UPDATE provider_limit_scope SET cooldown_until = $2, cooldown_reason = 'subscription_window' WHERE id = $1")
        .bind(own)
        .bind(until - chrono::Duration::seconds(1))
        .execute(&fixture.pool)
        .await?;
    let snapshot = list(&router).await?;
    let row = credential(&snapshot, "apikey", &name);
    assert_eq!(row["livePermits"], 1);
    assert_eq!(
        row["cooldown"],
        json!({"until": "2099-12-31T23:59:59.000Z", "reason": "subscription_window"})
    );
    assert_eq!(
        row["effectiveCooldown"],
        json!({"until": "2100-01-01T00:00:00.000Z", "reason": "provider_rate_limited"})
    );
    assert_eq!(
        scope(&snapshot, shared)["cooldown"],
        row["effectiveCooldown"]
    );
    assert_eq!(scope(&snapshot, shared)["livePermits"], 1);

    let blocked = put(&router, &name, Some(0), None).await?;
    blocked.assert_error(StatusCode::CONFLICT, "conflict", LIVE_PERMITS);
    assert_eq!(
        credential(&list(&router).await?, "apikey", &name)["maxConcurrent"],
        1
    );
    assert_eq!(
        put(&router, &name, Some(0), Some(shared)).await?.status,
        StatusCode::NO_CONTENT
    );
    let clipped = admin(
        &router,
        "PATCH",
        &format!("{SCOPES}/{shared}"),
        Some(json!({"maxConcurrent": 0})),
    )
    .await?;
    assert_eq!(clipped.status, StatusCode::OK);
    let snapshot = list(&router).await?;
    assert_eq!(credential(&snapshot, "apikey", &name)["livePermits"], 1);
    assert_eq!(scope(&snapshot, shared)["livePermits"], 1);
    assert_eq!(scope(&snapshot, shared)["maxConcurrent"], 0);

    finish(&fixture, fence).await?;
    assert_eq!(
        put(&router, &name, None, None).await?.status,
        StatusCode::NO_CONTENT
    );
    let snapshot = list(&router).await?;
    assert_eq!(credential(&snapshot, "apikey", &name)["livePermits"], 0);
    assert_eq!(scope(&snapshot, shared)["livePermits"], 0);
    Ok(())
}

#[tokio::test]
async fn capacity_recovery_unblocks_queued_work_only_on_explicit_operator_request() -> TestResult {
    use patina_store::provider_capacity::{CreditSignal, observe_credit};
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let (name, _) = create_key(&fixture).await?;
    let shared = create_scope(&router, Some(3)).await?;
    assert_eq!(
        put(&router, &name, Some(2), Some(shared)).await?.status,
        StatusCode::NO_CONTENT
    );
    let worker = queue(&fixture, &name).await?;
    let run = claim(&fixture, &worker).await?.ok_or("missing claim")?;
    observe_credit(&fixture.pool, run, CreditSignal::StructuredRefusal).await?;
    assert_eq!(
        finish_run(&fixture.pool, run, Finished::Cancelled).await?,
        FinishState::Finished
    );
    let next = queue(&fixture, &name).await?;
    assert!(claim(&fixture, &next).await?.is_none());
    let path = format!("{ROOT}/credentials/apikey/{name}");
    let body = json!({"maxConcurrent":2,"sharedScopeId":shared,"clearCreditExhaustion":true});
    let unauthorized = call(&router, fixture.request("PUT", &path), Some(body.clone())).await?;
    assert_eq!(unauthorized.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        put(&router, &name, Some(2), Some(shared)).await?.status,
        StatusCode::NO_CONTENT
    );
    let stale = json!({"maxConcurrent":1,"sharedScopeId":shared,"clearCreditExhaustion":true});
    assert_eq!(
        admin(&router, "PUT", &path, Some(stale)).await?.status,
        StatusCode::CONFLICT
    );
    assert_eq!(
        credential(&list(&router).await?, "apikey", &name)["creditExhausted"],
        true
    );
    assert_eq!(
        admin(&router, "PUT", &path, Some(body)).await?.status,
        StatusCode::NO_CONTENT
    );
    let snapshot = list(&router).await?;
    let row = credential(&snapshot, "apikey", &name);
    assert_eq!(row["creditExhausted"], false);
    assert_eq!(row["maxConcurrent"], 2);
    assert_eq!(row["sharedScopeId"], shared.to_string());
    next.heartbeat(&fixture.pool, 60000).await?;
    finish(
        &fixture,
        claim(&fixture, &next)
            .await?
            .ok_or("queued run remained blocked")?,
    )
    .await
}

#[tokio::test]
async fn capacity_validates_paths_bodies_and_scope_ownership() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let (name, key_id) = create_key(&fixture).await?;
    let path = format!("{ROOT}/credentials/apikey/{name}");
    let unknown = Uuid::now_v7();
    put(&router, &unknown.to_string(), None, None)
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The provider credential was not found.",
        );
    for reply in [
        put(&router, &name, None, Some(unknown)).await?,
        admin(
            &router,
            "PATCH",
            &format!("{SCOPES}/{unknown}"),
            Some(json!({"maxConcurrent": null})),
        )
        .await?,
    ] {
        reply.assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The shared provider capacity scope was not found.",
        );
    }
    assert_eq!(
        credential(&list(&router).await?, "apikey", &name)["scopeId"],
        Value::Null
    );
    assert_eq!(
        put(&router, &name, None, None).await?.status,
        StatusCode::NO_CONTENT
    );
    let own = own_scope_id(&fixture, key_id).await?;
    let self_mapping = put(&router, &name, None, Some(own)).await?;
    assert_validation(&self_mapping, "sharedScopeId");
    for (method, uri, value, field) in [
        (
            "PUT",
            path.clone(),
            json!({"maxConcurrent": -1, "sharedScopeId": null}),
            "maxConcurrent",
        ),
        (
            "PUT",
            path.clone(),
            json!({"maxConcurrent": 2_147_483_648_i64, "sharedScopeId": null}),
            "maxConcurrent",
        ),
        (
            "PUT",
            path.clone(),
            json!({"maxConcurrent": 1.5, "sharedScopeId": null}),
            "maxConcurrent",
        ),
        (
            "PUT",
            path.clone(),
            json!({"maxConcurrent": null, "sharedScopeId": "bogus"}),
            "sharedScopeId",
        ),
        (
            "PUT",
            path.clone(),
            json!({"maxConcurrent": null}),
            "sharedScopeId",
        ),
        (
            "PUT",
            path,
            json!({"maxConcurrent": null, "sharedScopeId": null, "cooldown": null}),
            "request",
        ),
        (
            "PUT",
            format!("{ROOT}/credentials/nope/{name}"),
            json!({}),
            "kind",
        ),
        (
            "PUT",
            format!("{ROOT}/credentials/apikey/Invalid"),
            json!({}),
            "name",
        ),
        ("POST", SCOPES.into(), json!({}), "maxConcurrent"),
        ("POST", SCOPES.into(), json!([]), "request"),
        (
            "PATCH",
            format!("{SCOPES}/bogus"),
            json!({"maxConcurrent": null}),
            "scopeId",
        ),
    ] {
        assert_validation(&admin(&router, method, &uri, Some(value)).await?, field);
    }
    Ok(())
}

fn assert_validation(reply: &Reply, field: &str) {
    reply.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        &format!("The request is not valid: {field}."),
    );
}

#[tokio::test]
async fn every_capacity_route_requires_admin_authorization() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    for (method, path) in [
        ("GET", ROOT),
        ("PUT", "/admin/v1/provider-capacity/credentials/apikey/test"),
        ("POST", SCOPES),
        (
            "PATCH",
            "/admin/v1/provider-capacity/scopes/00000000-0000-0000-0000-000000000000",
        ),
    ] {
        let reply = call(&router, fixture.request(method, path), None).await?;
        reply.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            ADMIN_UNAUTHENTICATED,
        );
        assert_eq!(reply.headers["cache-control"], "no-store");
    }
    Ok(())
}

#[tokio::test]
async fn claim_and_membership_edit_cannot_both_succeed_against_a_closed_scope() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let (name, key_id) = create_key(&fixture).await?;
    let shared = create_scope(&router, Some(0)).await?;
    assert_eq!(
        put(&router, &name, None, None).await?.status,
        StatusCode::NO_CONTENT
    );
    let worker = queue(&fixture, &name).await?;

    let mut gate = fixture.pool.begin().await?;
    query("SELECT id FROM provider_key WHERE id = $1 FOR NO KEY UPDATE")
        .bind(key_id)
        .fetch_one(&mut *gate)
        .await?;
    let key_path = format!("{ROOT}/credentials/apikey/{name}");
    let edit = admin(
        &router,
        "PUT",
        &key_path,
        Some(json!({"maxConcurrent": null, "sharedScopeId": shared})),
    );
    let claim = claim(&fixture, &worker);
    tokio::pin!(edit, claim);
    tokio::select! {
        result = &mut edit => panic!("membership edit bypassed the credential lock: {}", result?.status),
        result = &mut claim => panic!("claim completed before the credential lock was released: {:?}", result?.map(|fence| fence.run_id)),
        () = tokio::time::sleep(Duration::from_millis(100)) => {}
    }
    gate.commit().await?;
    let (edited, claimed) = timeout(crate::DB_TIMEOUT, async { tokio::join!(edit, claim) }).await?;
    let (edited, claimed) = (edited?, claimed?);
    let snapshot = list(&router).await?;
    let row = credential(&snapshot, "apikey", &name);
    if let Some(fence) = claimed {
        edited.assert_error(StatusCode::CONFLICT, "conflict", LIVE_PERMITS);
        assert_eq!(row["sharedScopeId"], Value::Null);
        assert_eq!(row["livePermits"], 1);
        finish(&fixture, fence).await?;
    } else {
        assert_eq!(edited.status, StatusCode::NO_CONTENT, "{}", edited.json);
        assert_eq!(row["sharedScopeId"], shared.to_string());
        assert_eq!(row["livePermits"], 0);
    }
    assert_eq!(scope(&snapshot, shared)["livePermits"], 0);
    Ok(())
}
