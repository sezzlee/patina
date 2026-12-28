use std::time::Duration;

use axum::{
    Router,
    http::{Request, StatusCode, request::Builder},
};
use chrono::DateTime;
use patina_api::router_with_admin;
use serde_json::{Value, json};
use sqlx::{query, query_scalar};
use uuid::Uuid;

use super::{ADMIN_KEY, ADMIN_UNAUTHENTICATED, Fixture, TestResult, call};

const PROFILES: &str = "/admin/v1/profiles";

fn admin(fixture: &Fixture) -> Router {
    router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    )
}

fn publish_path(id: &str) -> String {
    format!("{PROFILES}/{id}/revisions")
}

fn authorized(request: Builder) -> Builder {
    request.header("authorization", format!("Bearer {ADMIN_KEY}"))
}

fn publish_input(display_name: &str) -> Value {
    json!({
        "displayName": display_name,
        "adapterKind": "agent",
        "adapter": "patina",
        "capabilities": {
            "textStreaming": true, "tools": false, "approvals": false,
            "structuredOutput": true
        },
        "limits": { "deadlineMs": 1000, "maxOutputTokens": 128 }
    })
}

#[tokio::test]
async fn model_catalog_profile_publish_validates_efforts_and_output_limits() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = publish_path(&fixture.profile);
    let mut input = publish_input("Model policy");
    input["credentialRef"] = json!("chatgpt:catalog-test");
    input["settings"] = json!({
        "model": "gpt-5.4",
        "reasoningEffortsByModel": {"gpt-4o-2024-08-06": ["high"]}
    });
    let publish = |input| call(&router, authorized(Request::post(&path)), Some(input));
    let missing_model = publish(input.clone()).await?;
    assert_eq!(missing_model.status, StatusCode::BAD_REQUEST);
    assert_eq!(missing_model.json["code"], "invalid_request");
    assert_eq!(
        missing_model.json["message"],
        "The request is not valid: settings.reasoningEffortsByModel.gpt-4o-2024-08-06."
    );

    input["allowedModels"] = json!(["gpt-4o-2024-08-06", "unknown-model"]);
    let unsupported = publish(input.clone()).await?;
    assert_eq!(unsupported.status, StatusCode::BAD_REQUEST);
    assert_eq!(unsupported.json["code"], "invalid_request");
    assert_eq!(
        unsupported.json["message"],
        "The request is not valid: settings.reasoningEffortsByModel.gpt-4o-2024-08-06.0."
    );

    input["settings"] = json!({
        "model": "gpt-5.4",
        "allowedReasoningEfforts": ["high"]
    });
    let inherited = publish(input.clone()).await?;
    assert_eq!(inherited.status, StatusCode::BAD_REQUEST);
    assert_eq!(inherited.json["code"], "invalid_request");
    assert_eq!(
        inherited.json["message"],
        "The request is not valid: settings.allowedReasoningEfforts.0."
    );

    input["settings"]["reasoningEffortsByModel"] = json!({
        "gpt-5.4": ["high"], "gpt-4o-2024-08-06": [], "unknown-model": ["high"]
    });
    input["settings"]["effort"] = json!("high");
    let default_effort = publish(input.clone()).await?;
    assert_eq!(default_effort.status, StatusCode::BAD_REQUEST);
    assert_eq!(default_effort.json["code"], "invalid_request");
    assert_eq!(
        default_effort.json["message"],
        "The request is not valid: settings.effort."
    );
    input["settings"].as_object_mut().unwrap().remove("effort");

    input["limits"]["maxOutputTokens"] = json!(16_385);
    let over_limit = publish(input.clone()).await?;
    assert_eq!(over_limit.status, StatusCode::BAD_REQUEST);
    assert_eq!(over_limit.json["code"], "invalid_request");
    assert_eq!(
        over_limit.json["message"],
        "The request is not valid: limits.maxOutputTokens (model gpt-4o-2024-08-06 supports at most 16384)."
    );

    input["limits"]["maxOutputTokens"] = json!(16_384);
    let name = format!("efforts-{}", Uuid::now_v7());
    query("INSERT INTO subscription_account (name, provider, models) VALUES ($1, 'chatgpt', $2)")
        .bind(&name)
        .bind(
            json!([{"id":"unknown-model", "displayName":null, "efforts":["low"],
                     "capabilities":{"thinkingSupported":true,"reasoningEfforts":["low"]}}]),
        )
        .execute(&fixture.pool)
        .await?;
    input["credentialRef"] = json!(format!("chatgpt:{name}"));
    let restricted = publish(input.clone()).await?;
    assert_eq!(restricted.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        restricted.json["message"],
        "The request is not valid: settings.reasoningEffortsByModel.unknown-model.0."
    );
    input["credentialRef"] = json!("chatgpt:catalog-test");
    let published = publish(input.clone()).await?;
    assert_eq!(published.status, StatusCode::CREATED, "{}", published.json);
    let profiles = call(&router, authorized(Request::get(PROFILES)), None).await?;
    let latest = profiles.json["profiles"]
        .as_array()
        .ok_or("expected profiles")?
        .iter()
        .find(|profile| profile["id"] == fixture.profile)
        .ok_or("expected published profile")?;
    input["settings"]["sandboxMode"] = json!("on_demand");
    assert_eq!(latest["settings"], input["settings"]);
    Ok(())
}

#[tokio::test]
async fn publishes_and_lists_latest_profile_with_ts_wire_fields() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = format!("admin-profile-{}", Uuid::now_v7());
    let path = publish_path(&id);
    let first = call(
        &router,
        authorized(Request::post(&path)),
        Some(publish_input("  First revision  ")),
    )
    .await?;
    assert_eq!(first.status, StatusCode::CREATED);
    let created_at = first.json["createdAt"].as_str().unwrap();
    assert!(DateTime::parse_from_rfc3339(created_at).is_ok());
    assert!(created_at.ends_with('Z') && created_at.len() == 24);
    let mut expected = publish_input("First revision");
    expected["limits"]["maxModelCalls"] = json!(1000);
    expected["capabilities"]["imageInput"] = json!(false);
    expected["id"] = json!(id);
    expected["revision"] = json!(1);
    expected["settings"] = json!({"sandboxMode":"on_demand"});
    expected["credentialRef"] = Value::Null;
    expected["allowedModels"] = json!([]);
    expected["createdAt"] = json!(created_at);
    expected["applications"] = json!([]);
    assert_eq!(first.json, expected);

    let application_name: String = query_scalar("SELECT name FROM application WHERE id = $1")
        .bind(fixture.app)
        .fetch_one(&fixture.pool)
        .await?;
    query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
        .bind(fixture.app)
        .bind(&id)
        .execute(&fixture.pool)
        .await?;

    let mut input = publish_input("Second revision");
    input["limits"] = json!({"maxOutputTokens":128,"maxModelCalls":null});
    input["credentialRef"] = json!(format!(" chatgpt:{id} "));
    input["allowedModels"] = json!(["provider/model-2", "model-3"]);
    input["settings"] = json!({
        "model": "model-1",
        "identity": "  Keep this whitespace  ",
        "sandboxMode":"off",
        "toolPolicy": {
            "webSearch": { "mode": "cached", "domains": ["example.com"] },
            "gateway": { "mode": "allowlist", "tools": [] }
        },
        "adapterOption": { "nested": [null, true, 42] }
    });
    let second = call(
        &router,
        authorized(Request::post(&path)),
        Some(input.clone()),
    )
    .await?;
    assert_eq!(second.status, StatusCode::CREATED);
    assert_eq!(second.json["revision"], 2);
    assert_eq!(second.json["limits"], input["limits"]);
    assert_eq!(second.json["adapter"], "patina");
    assert_eq!(second.json["displayName"], "Second revision");
    assert_eq!(second.json["credentialRef"], format!("chatgpt:{id}"));
    assert_eq!(second.json["settings"], input["settings"]);
    assert_eq!(second.json["allowedModels"], input["allowedModels"]);
    assert_eq!(
        second.json["applications"],
        json!([{"id": fixture.app, "name": application_name}])
    );

    let list = call(&router, authorized(Request::get(PROFILES)), None).await?;
    assert_eq!(list.status, StatusCode::OK);
    let own: Vec<_> = list.json["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|profile| profile["id"] == id)
        .collect();
    assert_eq!(own, vec![&second.json]);

    for prefix in ["antigravity", "claude"] {
        let mut ref_input = publish_input(&format!("{prefix} revision"));
        ref_input["credentialRef"] = json!(format!("{prefix}:{id}"));
        let published = call(&router, authorized(Request::post(&path)), Some(ref_input)).await?;
        assert_eq!(published.status, StatusCode::CREATED);
        assert_eq!(published.json["credentialRef"], format!("{prefix}:{id}"));
    }

    let original: Value = query_scalar(
        "SELECT settings FROM profile_revision WHERE profile_id = $1 AND revision = 1",
    )
    .bind(&id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(original, first.json["settings"]);
    Ok(())
}

#[tokio::test]
async fn revision_history_lists_summaries_newest_first_and_hides_unknown_profiles() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = format!("admin-profile-{}", Uuid::now_v7());
    let path = publish_path(&id);

    let unknown = call(&router, authorized(Request::get(&path)), None).await?;
    unknown.assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The profile was not found.",
    );
    let invalid = call(
        &router,
        authorized(Request::get(publish_path("Not_A_Profile"))),
        None,
    )
    .await?;
    assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
    assert_eq!(invalid.json["code"], "invalid_request");

    let first = call(
        &router,
        authorized(Request::post(&path)),
        Some(publish_input("First")),
    )
    .await?;
    assert_eq!(first.status, StatusCode::CREATED);
    let mut input = publish_input("Second");
    input["limits"] = json!({"maxOutputTokens":256,"maxModelCalls":null});
    input["credentialRef"] = json!(format!("chatgpt:{id}"));
    input["allowedModels"] = json!(["provider/model-2"]);
    input["settings"] = json!({"model": "model-1", "identity": "must not leak"});
    let second = call(&router, authorized(Request::post(&path)), Some(input)).await?;
    assert_eq!(second.status, StatusCode::CREATED);

    let history = call(&router, authorized(Request::get(&path)), None).await?;
    assert_eq!(history.status, StatusCode::OK, "{}", history.json);
    assert_eq!(
        history.json,
        json!({"revisions": [
            {
                "revision": 2,
                "createdAt": second.json["createdAt"],
                "model": "model-1",
                "credentialRef": format!("chatgpt:{id}"),
                "allowedModels": ["provider/model-2"],
                "limits": {"maxOutputTokens": 256, "maxModelCalls": null},
            },
            {
                "revision": 1,
                "createdAt": first.json["createdAt"],
                "model": null,
                "credentialRef": null,
                "allowedModels": [],
                "limits": {"deadlineMs": 1000, "maxModelCalls": 1000, "maxOutputTokens": 128},
            },
        ]})
    );
    Ok(())
}

#[tokio::test]
async fn concurrent_publishes_create_consecutive_revisions_and_return_their_own_settings()
-> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = format!("admin-profile-{}", Uuid::now_v7());
    let path = publish_path(&id);
    let mut first = publish_input("First request");
    first["settings"] = json!({"model": "first"});
    let mut second = publish_input("Second request");
    second["settings"] = json!({"model": "second"});
    let (first, second) = tokio::try_join!(
        call(&router, authorized(Request::post(&path)), Some(first)),
        call(&router, authorized(Request::post(&path)), Some(second)),
    )?;
    assert_eq!(first.status, StatusCode::CREATED);
    assert_eq!(second.status, StatusCode::CREATED);
    assert_eq!(first.json["settings"]["model"], "first");
    assert_eq!(second.json["settings"]["model"], "second");
    assert_eq!(first.json["displayName"], "First request");
    assert_eq!(second.json["displayName"], "Second request");
    let mut revisions = [
        first.json["revision"].as_i64().unwrap(),
        second.json["revision"].as_i64().unwrap(),
    ];
    revisions.sort_unstable();
    assert_eq!(revisions, [1, 2]);
    let stored: Vec<i32> = query_scalar(
        "SELECT revision FROM profile_revision WHERE profile_id = $1 ORDER BY revision",
    )
    .bind(&id)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(stored, [1, 2]);
    Ok(())
}

#[tokio::test]
async fn publish_with_a_mismatched_expected_revision_is_a_conflict_and_writes_nothing() -> TestResult
{
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = format!("admin-profile-{}", Uuid::now_v7());
    let path = publish_path(&id);
    let publish = |name: &str, expected: Value| {
        let mut input = publish_input(name);
        input["expectedRevision"] = expected;
        call(&router, authorized(Request::post(&path)), Some(input))
    };

    assert_eq!(
        publish("First", json!(0)).await?.status,
        StatusCode::CREATED
    );
    for (expected, label) in [(0, "taken id"), (2, "ahead")] {
        let rejected = publish("Second", json!(expected)).await?;
        assert_eq!(rejected.status, StatusCode::CONFLICT, "{label}");
        assert_eq!(rejected.json["code"], "conflict", "{label}");
    }
    let matching = publish("Renamed", json!(1)).await?;
    assert_eq!(matching.status, StatusCode::CREATED);
    assert_eq!(matching.json["revision"], 2);
    let negative = publish("Negative", json!(-1)).await?;
    assert_eq!(negative.status, StatusCode::BAD_REQUEST);

    let stored: (String, i64) = sqlx::query_as(
        "SELECT p.display_name, count(r.revision) FROM profile p
         JOIN profile_revision r ON r.profile_id = p.id
         WHERE p.id = $1 GROUP BY p.display_name",
    )
    .bind(&id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(stored, ("Renamed".to_owned(), 2));
    Ok(())
}

#[tokio::test]
async fn invalid_profile_requests_report_the_ts_field_path() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = format!("admin-profile-{}", Uuid::now_v7());
    let path = publish_path(&id);
    for (key, value, field) in [
        ("settings", json!([]), "settings"),
        (
            "settings",
            json!({"identity": " \u{feff} "}),
            "settings.identity",
        ),
        (
            "settings",
            json!({"toolPolicy": null}),
            "settings.toolPolicy",
        ),
        (
            "settings",
            json!({"toolPolicy": {"native": "full", "gateway": {"mode": "all"}}}),
            "settings.toolPolicy",
        ),
        ("settings", json!({"tools": "full"}), "settings.tools"),
        (
            "settings",
            json!({"rustBoxRequired": true}),
            "settings.rustBoxRequired",
        ),
        (
            "settings",
            json!({"toolPolicy": {"gateway": {"mode": "all"}, "extra": true}}),
            "settings.toolPolicy",
        ),
        (
            "settings",
            json!({"toolPolicy": {"gateway": {"mode": "allowlist", "tools": [""]}}}),
            "settings.toolPolicy.gateway.tools.0",
        ),
        (
            "settings",
            json!({"toolPolicy": {"gateway": {"mode": "all"},
                "webSearch": {"mode": "cached", "domains": ["https://example.com"]}}}),
            "settings.toolPolicy.webSearch.domains.0",
        ),
        (
            "settings",
            json!({"toolPolicy": {"gateway": {"mode": "all"},
                "webSearch": {"mode": "off", "domains": ["example.com"]}}}),
            "settings.toolPolicy.webSearch.domains",
        ),
        ("credentialRef", json!("env:OPENAI_KEY"), "credentialRef"),
        ("credentialRef", json!("apikey:-bad"), "credentialRef"),
        ("credentialRef", json!("chatgpt:"), "credentialRef"),
        ("credentialRef", json!("antigravity:"), "credentialRef"),
        ("credentialRef", json!("claude:"), "credentialRef"),
        ("allowedModels", json!(["invalid model"]), "allowedModels.0"),
        (
            "limits",
            json!({"deadlineMs": 0, "maxOutputTokens": 128}),
            "limits.deadlineMs",
        ),
        ("limits", json!([1000, 128]), "limits"),
        ("unexpected", json!(true), "request"),
    ] {
        let mut input = publish_input("Invalid revision");
        input[key] = value;
        let reply = call(&router, authorized(Request::post(&path)), Some(input)).await?;
        reply.assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            &format!("The request is not valid: {field}."),
        );
    }
    let mut input = publish_input("Invalid capabilities");
    input["capabilities"]["unknownCapability"] = json!(false);
    let reply = call(&router, authorized(Request::post(&path)), Some(input)).await?;
    reply.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: capabilities.",
    );
    let stored: bool = query_scalar("SELECT EXISTS(SELECT FROM profile WHERE id = $1)")
        .bind(&id)
        .fetch_one(&fixture.pool)
        .await?;
    assert!(!stored);
    Ok(())
}

#[tokio::test]
async fn profile_routes_require_admin_credentials() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = format!("admin-profile-{}", Uuid::now_v7());
    let path = publish_path(&id);
    for reply in [
        call(&router, Request::get(PROFILES), None).await?,
        call(
            &router,
            fixture.request("POST", &path),
            Some(publish_input("Denied")),
        )
        .await?,
    ] {
        reply.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            ADMIN_UNAUTHENTICATED,
        );
    }
    Ok(())
}

#[tokio::test]
async fn session_creation_uses_the_published_revision_and_keeps_existing_pins() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = format!("admin-profile-{}", Uuid::now_v7());
    let path = publish_path(&id);
    let mut input = publish_input("First revision");
    input["credentialRef"] = json!(format!("apikey:{id}"));
    let first = call(
        &router,
        authorized(Request::post(&path)),
        Some(input.clone()),
    )
    .await?;
    assert_eq!(first.status, StatusCode::CREATED);
    query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
        .bind(fixture.app)
        .bind(&id)
        .execute(&fixture.pool)
        .await?;
    let first_session = call(
        &router,
        fixture.request("POST", "/v1/sessions"),
        Some(json!({"agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":id,"revision":1}}}})),
    )
    .await?;
    assert_eq!(first_session.status, StatusCode::CREATED);
    assert_eq!(first_session.json["profileRevision"], 1);

    input["settings"] = json!({"model": "second"});
    let second = call(&router, authorized(Request::post(&path)), Some(input)).await?;
    assert_eq!(second.status, StatusCode::CREATED);
    assert_eq!(second.json["revision"], 2);
    for (body, revision) in [
        (
            json!({"agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":id,"revision":2}}}}),
            2,
        ),
        (
            json!({"agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":id,"revision":1}}}}),
            1,
        ),
    ] {
        let session = call(&router, fixture.request("POST", "/v1/sessions"), Some(body)).await?;
        assert_eq!(session.status, StatusCode::CREATED);
        assert_eq!(session.json["profileId"], id);
        assert_eq!(session.json["profileRevision"], revision);
    }
    let first_id: Uuid = first_session.json["id"].as_str().unwrap().parse()?;
    let stored: i32 =
        query_scalar("SELECT profile_revision FROM session WHERE application_id = $1 AND id = $2")
            .bind(fixture.app)
            .bind(first_id)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(stored, 1);
    Ok(())
}

#[tokio::test]
async fn admin_mcp_profile_reads_keep_defaults_without_opaque_settings() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = super::admin_mcp::router(&fixture);
    let mut input = publish_input("MCP settings");
    input["settings"] = json!({"sandboxMode":"on_demand","model":"fixture","effort":"low","identity":"private","custom":{"token":"private"}});
    let path = publish_path(&fixture.profile);
    let panel = call(
        &router,
        authorized(Request::post(&path)),
        Some(input.clone()),
    )
    .await?;
    assert_eq!(panel.json["settings"], input["settings"]);
    query(
        "UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1 AND revision=$3",
    )
    .bind(&fixture.profile)
    .bind(json!({"tools":"read-only-shell","rustBoxRequired":true}))
    .bind(panel.json["revision"].as_i64().unwrap())
    .execute(&fixture.pool)
    .await?;
    let read = call(&router, super::admin_mcp::mcp(Request::get(PROFILES)), None).await?;
    let profile = read.json["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == fixture.profile)
        .unwrap();
    assert_eq!(
        profile["settings"],
        json!({"sandboxMode":"on_demand","model":"fixture","effort":"low"})
    );
    let write = call(
        &router,
        super::admin_mcp::mcp(Request::post(&path)),
        Some(input.clone()),
    )
    .await?;
    assert_eq!(write.status, StatusCode::FORBIDDEN);
    let mut restricted = input.clone();
    restricted["settings"] = json!({"sandboxMode":"on_demand","model":"fixture","effort":"medium"});
    let write = call(
        &router,
        super::admin_mcp::mcp(Request::post(&path)),
        Some(restricted),
    )
    .await?;
    assert_eq!(write.status, StatusCode::CREATED);
    let read = call(&router, authorized(Request::get(PROFILES)), None).await?;
    let profile = read.json["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == fixture.profile)
        .unwrap();
    let mut kept = input["settings"].clone();
    kept["effort"] = json!("medium");
    assert_eq!(profile["settings"], kept);
    let stored: Value = query_scalar(
        "SELECT settings FROM profile_revision WHERE profile_id=$1 ORDER BY revision DESC LIMIT 1",
    )
    .bind(&fixture.profile)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(stored, kept);
    Ok(())
}
