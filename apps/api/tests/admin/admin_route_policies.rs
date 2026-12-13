use std::time::Duration;

use axum::{
    Router,
    http::{Request, StatusCode, header::CACHE_CONTROL, request::Builder},
};
use chrono::{DateTime, TimeDelta, Utc};
use patina_api::router_with_admin;
use serde_json::{Value, json};
use sqlx::{PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::{ADMIN_KEY, ADMIN_UNAUTHENTICATED, Fixture, TestResult, call};
use crate::{Reply, prompt};

const DEPLOYMENT: &str = "/admin/v1/profiles/deployment";
const BAD_POLICY: &str = "The application or an approved deployment could not be found.";
const BAD_DEPLOYMENT: &str = "The deployment or its qualification is invalid.";
const PINNED_ROUTE: &str = "The pinned execution route is unavailable.";

fn admin(fixture: &Fixture) -> Router {
    router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    )
}

fn policy_path(app: Uuid) -> String {
    format!("/admin/v1/profiles/route-policies/{app}")
}

fn authorized(request: Builder) -> Builder {
    request.header("authorization", format!("Bearer {ADMIN_KEY}"))
}

fn policy(deployments: &[Value]) -> Value {
    json!({
        "tenantId": "Tenant:admin",
        "routeId": "default.route",
        "dataPolicy": "standard",
        "requires": ["textStreaming", "structuredOutput"],
        "deployments": deployments
    })
}

fn member(profile_id: &str, revision: i32) -> Value {
    json!({ "profileId": profile_id, "profileRevision": revision })
}

async fn dispatch(pool: &PgPool, profile_id: &str, revision: i32) -> TestResult {
    let scopes = ["pool", "account", "model"].map(|kind| format!("{profile_id}:{revision}:{kind}"));
    let mut tx = pool.begin().await?;
    query(
        "INSERT INTO dispatch_quota (scope, max_attempts, window_ms, max_concurrent)
         SELECT scope, 10, 60000, 2 FROM unnest($1::text[]) AS quota(scope)",
    )
    .bind(&scopes[..])
    .execute(&mut *tx)
    .await?;
    query(
        "INSERT INTO dispatch_profile (profile_id, revision, pool_scope, account_scope, model_scope,
                                        qualified_request_tokens)
         VALUES ($1, $2, $3, $4, $5, 128)",
    )
    .bind(profile_id)
    .bind(revision)
    .bind(&scopes[0])
    .bind(&scopes[1])
    .bind(&scopes[2])
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn profile(fixture: &Fixture, adapter: &str, kind: &str, model: &str) -> TestResult<String> {
    let id = format!("route-policy-{}", Uuid::now_v7());
    query("INSERT INTO profile (id, display_name) VALUES ($1, 'Route policy fixture')")
        .bind(&id)
        .execute(&fixture.pool)
        .await?;
    query(
        "INSERT INTO profile_revision (profile_id, revision, adapter, adapter_kind, settings,
                capabilities, credential_ref, deadline_ms, max_output_tokens)
         VALUES ($1, 1, $2, $3::text::adapter_kind, $4, $5, 'apikey:test', 1000, 128),
                ($1, 2, $2, $3::text::adapter_kind, $4, $5, 'apikey:test', 1000, 128)",
    )
    .bind(&id)
    .bind(adapter)
    .bind(kind)
    .bind(json!({ "model": model }))
    .bind(json!({
        "textStreaming": false, "imageInput": false, "tools": false, "approvals": false,
        "structuredOutput": true, "nativeResume": false, "artifacts": false
    }))
    .execute(&fixture.pool)
    .await?;
    dispatch(&fixture.pool, &id, 1).await?;
    Ok(id)
}

async fn put(router: &Router, body: Value) -> TestResult<Reply> {
    call(router, authorized(Request::put(DEPLOYMENT)), Some(body)).await
}

fn assert_bad(reply: &Reply, message: &str) {
    reply.assert_error(StatusCode::BAD_REQUEST, "invalid_request", message);
}

fn assert_field(reply: &Reply, field: &str) {
    assert_bad(reply, &format!("The request is not valid: {field}."));
}

#[tokio::test]
async fn publishes_ordered_members_and_serializes_revisions_then_withdraws() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = policy_path(fixture.app);
    let id = profile(&fixture, "codex", "agent", "fixture").await?;
    dispatch(&fixture.pool, &id, 2).await?;
    query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
        .bind(fixture.app)
        .bind(&id)
        .execute(&fixture.pool)
        .await?;
    let body = policy(&[member(&id, 2), member(&id, 1)]);
    let mut first = body.clone();
    first["serviceClass"] = json!("background");
    let reply = call(&router, authorized(Request::post(&path)), Some(first)).await?;
    assert_eq!(reply.status, StatusCode::CREATED);
    assert_eq!(reply.headers[CACHE_CONTROL], "no-store");
    assert_eq!(
        reply.json,
        json!({ "tenantId": "Tenant:admin", "routeId": "default.route", "policyRevision": 1 })
    );

    let (left, right) = tokio::join!(
        call(
            &router,
            authorized(Request::post(&path)),
            Some(body.clone())
        ),
        call(&router, authorized(Request::post(&path)), Some(body)),
    );
    let (left, right) = (left?, right?);
    assert_eq!(left.status, StatusCode::CREATED);
    assert_eq!(right.status, StatusCode::CREATED);
    let mut revisions = [
        left.json["policyRevision"].as_i64().unwrap(),
        right.json["policyRevision"].as_i64().unwrap(),
    ];
    revisions.sort_unstable();
    assert_eq!(revisions, [2, 3]);

    let reply = call(&router, authorized(Request::post(&path)), Some(policy(&[]))).await?;
    assert_eq!(reply.status, StatusCode::CREATED);
    assert_eq!(reply.json["policyRevision"], 4);

    let rows: Vec<(i32, Option<String>, String, Vec<String>)> = query_as(
        "SELECT revision, service_class, data_policy, requires FROM route_policy
         WHERE application_id = $1 AND tenant_id = 'Tenant:admin' AND route_id = 'default.route'
         ORDER BY revision",
    )
    .bind(fixture.app)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(rows.len(), 4);
    for (row, revision) in rows.iter().zip(1..=4) {
        assert_eq!(row.0, revision);
        assert_eq!(row.1.as_deref(), Some("background"));
        assert_eq!(row.2, "standard");
        assert_eq!(row.3, ["textStreaming", "structuredOutput"]);
    }
    let members: Vec<(i32, String, i32, i32)> = query_as(
        "SELECT policy_revision, profile_id, profile_revision, \"position\" FROM route_policy_member
         WHERE application_id = $1 AND tenant_id = 'Tenant:admin' AND route_id = 'default.route'
         ORDER BY policy_revision, \"position\"",
    )
    .bind(fixture.app)
    .fetch_all(&fixture.pool)
    .await?;
    let expected: Vec<_> = (1..=3)
        .flat_map(|revision| [(revision, id.clone(), 2, 0), (revision, id.clone(), 1, 1)])
        .collect();
    assert_eq!(members, expected);
    Ok(())
}

#[tokio::test]
async fn publication_rejects_unknown_application_unapproved_profile_and_missing_dispatch()
-> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = policy_path(fixture.app);
    let id = profile(&fixture, "codex", "agent", "fixture").await?;
    for (path, body) in [
        (policy_path(Uuid::now_v7()), policy(&[])),
        (path.clone(), policy(&[member(&id, 1)])),
        (path, policy(&[member(&fixture.profile, 1)])),
    ] {
        let reply = call(&router, authorized(Request::post(path)), Some(body)).await?;
        assert_bad(&reply, BAD_POLICY);
    }
    let count: i64 = query_scalar("SELECT count(*) FROM route_policy WHERE application_id = $1")
        .bind(fixture.app)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(count, 0);
    Ok(())
}

fn qualification(model: &str, direct: bool) -> Value {
    let (endpoint, isolation, corpus) = if direct {
        (
            "https://api.openai.com/v1/responses",
            "stateless/no-tools",
            "openai-responses-api-key/v1",
        )
    } else {
        (
            "https://api.openai.com/v1",
            "posix-process-group/native-none",
            "codex-api-key/v1",
        )
    };
    json!({
        "evidence": {
            "kind": "live", "model": model, "endpoint": endpoint,
            "authTransport": "api-key-header", "adapterBuild": "fixture-1",
            "image": format!("sha256:{}", "a".repeat(64)), "isolation": isolation,
            "corpusRevision": corpus, "observedAt": "2025-01-01T00:00:00.120000000045Z"
        },
        "validUntil": "2099-05-01T00:00:00.123999Z"
    })
}

fn deployment(id: &str) -> Value {
    json!({
        "profileId": id, "profileRevision": 1, "enabled": true, "transport": "api_key",
        "dataPolicies": ["standard", "restricted"],
        "evidenceRef": " report:fixture ", "eligibilityRef": " eligibility:fixture\t"
    })
}

#[tokio::test]
async fn configures_direct_and_codex_metadata_and_preserves_qualification_when_omitted()
-> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    for (adapter, kind, model) in [
        ("openai-responses", "model", "gpt-4.1-2025-04-14"),
        ("codex", "agent", "fixture"),
    ] {
        let id = profile(&fixture, adapter, kind, model).await?;
        let evidence = qualification(model, kind == "model");
        let mut body = deployment(&id);
        body["qualification"] = evidence.clone();
        assert_eq!(put(&router, body).await?.status, StatusCode::NO_CONTENT);
        let mut update = deployment(&id);
        update["dataPolicies"] = json!(["restricted"]);
        assert_eq!(put(&router, update).await?.status, StatusCode::NO_CONTENT);
        let row: (bool, String, Vec<String>, String, String, Value, DateTime<Utc>, i32) = query_as(
            "SELECT route_enabled, route_transport, route_data_policies, route_evidence_ref,
                    route_eligibility_ref, qualification, qualification_until, qualified_request_tokens
             FROM dispatch_profile WHERE profile_id = $1 AND revision = 1",
        )
        .bind(&id)
        .fetch_one(&fixture.pool)
        .await?;
        assert!(row.0);
        assert_eq!(row.1, "api_key");
        assert_eq!(row.2, ["restricted"]);
        assert_eq!(row.3, "report:fixture");
        assert_eq!(row.4, "eligibility:fixture");
        assert_eq!(row.5, evidence["evidence"]);
        assert_eq!(row.6, "2099-05-01T00:00:00.123Z".parse::<DateTime<Utc>>()?);
        assert_eq!(row.7, 128);
    }
    Ok(())
}

#[tokio::test]
async fn rejects_invalid_deployment_or_qualification_without_writing_partial_rows() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = profile(&fixture, "codex", "agent", "fixture").await?;
    let direct = profile(&fixture, "openai-responses", "model", "undated").await?;
    let invalid_codex = profile(&fixture, "codex", "agent", "").await?;
    dispatch(&fixture.pool, &fixture.profile, 1).await?;

    let mut without_dispatch = deployment(&id);
    without_dispatch["profileRevision"] = json!(2);
    for body in [
        deployment("missing-profile"),
        without_dispatch,
        deployment(&direct),
        deployment(&invalid_codex),
        deployment(&fixture.profile),
        deployment(&id),
    ] {
        assert_bad(&put(&router, body).await?, BAD_DEPLOYMENT);
    }
    let valid = qualification("fixture", false);
    for (field, value) in [
        ("model", json!("different-model")),
        ("endpoint", json!("https://api.openai.com/v1/responses")),
        ("isolation", json!("stateless/no-tools")),
        ("corpusRevision", json!("openai-responses-api-key/v1")),
        (
            "observedAt",
            json!(
                (Utc::now() + TimeDelta::days(1))
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            ),
        ),
    ] {
        let mut body = deployment(&id);
        body["qualification"] = valid.clone();
        body["qualification"]["evidence"][field] = value;
        assert_bad(&put(&router, body).await?, BAD_DEPLOYMENT);
    }
    let mut expired = deployment(&id);
    expired["qualification"] = valid.clone();
    expired["qualification"]["validUntil"] = json!("2025-01-01T00:00:00Z");
    assert_bad(&put(&router, expired).await?, BAD_DEPLOYMENT);

    let mut invalid_text = deployment(&id);
    invalid_text["qualification"] = valid;
    invalid_text["evidenceRef"] = json!("invalid\0reference");
    assert_bad(&put(&router, invalid_text).await?, BAD_DEPLOYMENT);

    let mut disabled = deployment(&id);
    disabled["enabled"] = json!(false);
    disabled["transport"] = json!("subscription");
    disabled["evidenceRef"] = Value::Null;
    disabled["eligibilityRef"] = Value::Null;
    assert_eq!(
        put(&router, disabled.clone()).await?.status,
        StatusCode::NO_CONTENT
    );
    disabled["transport"] = json!("api_key");
    assert_bad(&put(&router, disabled).await?, BAD_DEPLOYMENT);

    let row: (bool, String, Option<String>, Option<Value>, Option<DateTime<Utc>>) = query_as(
        "SELECT route_enabled, route_transport, route_evidence_ref, qualification, qualification_until
         FROM dispatch_profile WHERE profile_id = $1 AND revision = 1",
    )
    .bind(&id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(row, (false, "subscription".into(), None, None, None));
    Ok(())
}

#[tokio::test]
async fn validates_strict_policy_shape_and_lists() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = policy_path(fixture.app);
    for (key, value, field) in [
        ("tenantId", json!("no spaces"), "tenantId"),
        ("routeId", json!("Upper"), "routeId"),
        ("dataPolicy", json!("Upper"), "dataPolicy"),
        ("serviceClass", Value::Null, "serviceClass"),
        ("requires", json!(["tools", "tools"]), "requires"),
        ("requires", json!(vec!["tools"; 8]), "requires"),
        ("requires", json!(["unknown"]), "requires.0"),
        (
            "deployments",
            json!([member("test", 1), member("test", 1)]),
            "deployments",
        ),
        (
            "deployments",
            json!((1..=26).map(|i| member("test", i)).collect::<Vec<_>>()),
            "deployments",
        ),
        (
            "deployments",
            json!([member("test", 0)]),
            "deployments.0.profileRevision",
        ),
        (
            "deployments",
            json!([{"profileId": "test", "profileRevision": 1, "extra": true}]),
            "deployments.0",
        ),
        ("extra", json!(true), "request"),
    ] {
        let mut body = policy(&[]);
        body[key] = value;
        let reply = call(&router, authorized(Request::post(&path)), Some(body)).await?;
        assert_field(&reply, field);
    }
    let invalid_path = "/admin/v1/profiles/route-policies/00000000000000000000000000000000";
    assert_field(
        &call(
            &router,
            authorized(Request::post(invalid_path)),
            Some(policy(&[])),
        )
        .await?,
        "request",
    );
    Ok(())
}

#[tokio::test]
async fn validates_deployment_refinements_and_utc_timestamps() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    for (key, value, field) in [
        (
            "profileRevision",
            json!(2_147_483_648_i64),
            "profileRevision",
        ),
        ("transport", json!("subscription"), "request"),
        ("evidenceRef", Value::Null, "request"),
        ("eligibilityRef", Value::Null, "request"),
        ("evidenceRef", json!("  "), "evidenceRef"),
        ("eligibilityRef", json!("x".repeat(257)), "eligibilityRef"),
        ("qualification", Value::Null, "qualification"),
        ("dataPolicies", json!([]), "dataPolicies"),
        (
            "dataPolicies",
            json!(["standard", "standard"]),
            "dataPolicies",
        ),
        (
            "dataPolicies",
            json!((1..=26).map(|i| format!("policy-{i}")).collect::<Vec<_>>()),
            "dataPolicies",
        ),
        ("dataPolicies", json!(["Upper"]), "dataPolicies.0"),
    ] {
        let mut body = deployment(&fixture.profile);
        body[key] = value;
        assert_field(&put(&router, body).await?, field);
    }
    for (key, value) in [
        ("transport", json!("subscription")),
        ("evidenceRef", Value::Null),
    ] {
        let mut body = deployment(&fixture.profile);
        body["enabled"] = json!(false);
        body["qualification"] = qualification("fixture", false);
        body[key] = value;
        assert_field(&put(&router, body).await?, "request");
    }
    let mut missing = deployment(&fixture.profile);
    missing.as_object_mut().unwrap().remove("eligibilityRef");
    assert_field(&put(&router, missing).await?, "eligibilityRef");
    for (key, value) in [
        ("kind", json!("other")),
        ("authTransport", json!("bearer")),
        ("endpoint", json!("https://example.com/v1")),
        ("isolation", json!("other")),
        ("corpusRevision", json!("other")),
        ("image", json!("sha256:bad")),
        ("observedAt", json!("2025-01-01T00:00:00+00:00")),
        ("observedAt", json!("2025-02-29T00:00:00Z")),
        ("observedAt", json!("2025-01-01T00:00Z")),
    ] {
        let mut body = deployment(&fixture.profile);
        body["qualification"] = qualification("fixture", false);
        body["qualification"]["evidence"][key] = value;
        assert_field(
            &put(&router, body).await?,
            &format!("qualification.evidence.{key}"),
        );
    }
    let mut body = deployment(&fixture.profile);
    body["qualification"] = qualification("fixture", false);
    body["qualification"]["validUntil"] = json!("2099-01-01T00:00:00-01:00");
    assert_field(
        &put(&router, body.clone()).await?,
        "qualification.validUntil",
    );
    body["qualification"]["validUntil"] = json!("2099-01-01T00:00:00Z");
    body["qualification"]["evidence"]["extra"] = json!(true);
    assert_field(&put(&router, body).await?, "qualification.evidence");
    Ok(())
}

#[tokio::test]
async fn guards_both_admin_writes() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    for request in [
        Request::post(policy_path(fixture.app)),
        Request::put(DEPLOYMENT),
    ] {
        let reply = call(&router, request, Some(json!({}))).await?;
        reply.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            ADMIN_UNAUTHENTICATED,
        );
    }
    Ok(())
}

#[tokio::test]
async fn run_admission_still_refuses_native_placement_and_dispatch_profiles() -> TestResult {
    let fixture = Fixture::new().await?;
    let native = fixture.new_session().await?;
    let native_session = native.id("id");
    let dispatch_target = fixture.new_session().await?;
    let dispatch_session = dispatch_target.id("id");
    query("UPDATE session SET native_placement_candidate = true WHERE application_id = $1 AND id = $2")
        .bind(fixture.app)
        .bind(Uuid::parse_str(native_session)?)
        .execute(&fixture.pool)
        .await?;
    let reply = fixture
        .submit(native_session, "native-refusal", "", prompt("hello"))
        .await?;
    reply.assert_error(StatusCode::FORBIDDEN, "forbidden", PINNED_ROUTE);

    dispatch(&fixture.pool, &fixture.profile, 1).await?;
    let mut config = deployment(&fixture.profile);
    config["enabled"] = json!(false);
    config["evidenceRef"] = Value::Null;
    config["eligibilityRef"] = Value::Null;
    assert_eq!(
        put(&admin(&fixture), config).await?.status,
        StatusCode::NO_CONTENT
    );
    let reply = fixture
        .submit(dispatch_session, "dispatch-refusal", "", prompt("hello"))
        .await?;
    reply.assert_error(StatusCode::FORBIDDEN, "forbidden", PINNED_ROUTE);
    let count: i64 = query_scalar("SELECT count(*) FROM run WHERE application_id = $1")
        .bind(fixture.app)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(count, 0);
    Ok(())
}
