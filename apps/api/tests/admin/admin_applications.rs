use std::time::Duration;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, request::Builder},
};
use chrono::DateTime;
use patina_api::router_with_admin;
use patina_contracts::ApplicationId;
use patina_store::sessions::{AdmissionLock, lock_application_for_admission};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use sqlx::{query_scalar, types::Uuid};
use tower::ServiceExt as _;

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

fn v1_profiles(secret: &str) -> Builder {
    Request::get("/v1/profiles").header("authorization", format!("Bearer {secret}"))
}

fn assert_default_application(application: &Value, id: Uuid, name: &str) {
    let created_at = application["createdAt"].as_str().unwrap_or_default();
    assert!(DateTime::parse_from_rfc3339(created_at).is_ok());
    assert!(created_at.ends_with('Z') && created_at.len() == 24);
    assert_eq!(
        *application,
        json!({
            "id": id, "name": name, "createdAt": created_at,
            "limits": {
                "maxActiveRuns": 4, "maxActiveRunsPerTenant": null, "maxInputWaitMs": 604_800_000,
                "maxActiveWorkflowRuns": 32, "workflowCreditLimit": null, "maxQueuedRuns": 1000,
                "maxQueuedRunsPerTenant": null, "runQuota": null, "weight": 1
            },
            "retention": {"eventRetentionDays": 7, "runRetentionDays": 30},
            "attentionTimeoutHours": 24,
            "toolGateway": null,
            "envelope": {
                "maxNativeTools": "none", "maxWebSearch": "live",
                "maxGatewayToolTimeoutSeconds": 3600, "allowSubscription": false,
                "allowApprovalForwarding": false, "boxNetworkHosts": [],
                "boxNetworkPackageSources": false
            }
        })
    );
}

#[tokio::test]
async fn create_and_issue_disclose_each_secret_once() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let name = format!("admin-{}", Uuid::now_v7());
    let input = json!({"name": name});
    let (first, second) = tokio::try_join!(
        call(&router, request("POST", ADMIN_PATH), Some(input.clone())),
        call(&router, request("POST", ADMIN_PATH), Some(input)),
    )?;
    let (created, conflict) = if first.status == StatusCode::CREATED {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.json);
    conflict.assert_error(
        StatusCode::CONFLICT,
        "conflict",
        "An application with this name already exists.",
    );
    assert_eq!(created.headers["cache-control"], "no-store");

    let application = &created.json["application"];
    let id: Uuid = application["id"].as_str().unwrap().parse()?;
    let initial_key = &created.json["apiKey"];
    let initial_secret = created.json["secret"].as_str().unwrap();
    assert_default_application(application, id, &name);
    assert_eq!(initial_key["label"], "initial");
    assert!(initial_key["revokedAt"].is_null());
    let hashes: Vec<Vec<u8>> = query_scalar("SELECT hash FROM api_key WHERE application_id = $1")
        .bind(id)
        .fetch_all(&fixture.pool)
        .await?;
    assert_eq!(hashes, vec![Sha256::digest(initial_secret).to_vec()]);
    assert_eq!(
        call(&router, v1_profiles(initial_secret), None)
            .await?
            .status,
        StatusCode::OK
    );

    let path = format!("{ADMIN_PATH}/{id}");
    let issued = call(
        &router,
        request("POST", &format!("{path}/keys")),
        Some(json!({"label": "  rotation  "})),
    )
    .await?;
    assert_eq!(issued.status, StatusCode::CREATED);
    assert_eq!(issued.headers["cache-control"], "no-store");
    let issued_secret = issued.json["secret"].as_str().unwrap();
    assert_ne!(initial_secret, issued_secret);
    for secret in [initial_secret, issued_secret] {
        let encoded = secret.strip_prefix("air_").unwrap();
        assert_eq!(encoded.len(), 43);
        assert!(
            encoded
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        );
    }
    assert_eq!(issued.json["apiKey"]["label"], "rotation");
    assert_eq!(
        call(&router, v1_profiles(issued_secret), None)
            .await?
            .status,
        StatusCode::OK
    );

    let list = call(&router, request("GET", ADMIN_PATH), None).await?;
    assert_eq!(list.status, StatusCode::OK);
    let rows = list.json["applications"].as_array().unwrap();
    assert_eq!(
        rows.iter().find(|row| row["id"] == application["id"]),
        Some(application)
    );
    let detail = call(&router, request("GET", &path), None).await?;
    assert_eq!(detail.status, StatusCode::OK);
    let mut expected_detail = application.clone();
    expected_detail["apiKeys"] = json!([initial_key, issued.json["apiKey"]]);
    expected_detail["profileIds"] = json!([]);
    assert_eq!(detail.json, expected_detail);
    for response in [list.json, detail.json] {
        let encoded = response.to_string();
        for forbidden in [initial_secret, issued_secret, "\"secret\"", "\"hash\""] {
            assert!(
                !encoded.contains(forbidden),
                "credential fields must be absent"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn key_revocation_is_scoped_immediate_and_idempotent() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = format!("{ADMIN_PATH}/{}", fixture.app);
    let issue = call(
        &router,
        request("POST", &format!("{path}/keys")),
        Some(json!({"label":"revoke me"})),
    )
    .await?;
    assert_eq!(issue.status, StatusCode::CREATED);
    let key = issue.json["apiKey"]["id"].as_str().unwrap();
    let secret = issue.json["secret"].as_str().unwrap();
    let other = Fixture::new().await?;
    let foreign = format!("{ADMIN_PATH}/{}/keys/{key}/revoke", other.app);
    call(&router, request("POST", &foreign), None)
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The API key was not found.",
        );
    assert_eq!(
        call(&router, v1_profiles(secret), None).await?.status,
        StatusCode::OK
    );

    let revoke = format!("{path}/keys/{key}/revoke");
    let revoked = call(&router, request("POST", &revoke), None).await?;
    assert_eq!(revoked.status, StatusCode::OK);
    let mut expected = issue.json["apiKey"].clone();
    let revoked_at = revoked.json["revokedAt"].as_str().unwrap();
    assert!(DateTime::parse_from_rfc3339(revoked_at).is_ok());
    expected["revokedAt"] = json!(revoked_at);
    assert_eq!(revoked.json, expected);
    call(&router, v1_profiles(secret), None)
        .await?
        .assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "A valid API key is required.",
        );
    let repeated = call(&router, request("POST", &revoke), None).await?;
    assert_eq!(repeated.status, StatusCode::OK);
    assert_eq!(repeated.json, revoked.json);
    Ok(())
}

#[tokio::test]
async fn patch_sets_clears_and_preserves_application_settings() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = format!("{ADMIN_PATH}/{}", fixture.app);
    let gateway = json!({"name": "app_tools", "url": "http://gateway.example/tools"});
    let quota = json!({"runs": 4, "windowSeconds": 172_800});
    let set = call(
        &router,
        request("PATCH", &path),
        Some(json!({
            "toolGateway": gateway,
            "limits": {
                "maxActiveRuns": 6, "maxActiveRunsPerTenant": 2,
                "maxActiveWorkflowRuns": 10, "workflowCreditLimit": 500, "runQuota": quota, "weight": 12
            }
        })),
    )
    .await?;
    assert_eq!(set.status, StatusCode::OK);
    assert_eq!(set.json["limits"]["maxActiveRunsPerTenant"], 2);
    assert_eq!(set.json["limits"]["workflowCreditLimit"], 500);
    assert_eq!(set.json["limits"]["runQuota"], quota);
    assert_eq!(set.json["toolGateway"], gateway);

    let rejected = call(
        &router,
        request("PATCH", &path),
        Some(json!({
            "retention": {"eventRetentionDays": 1, "runRetentionDays": 1},
            "toolGateway": null
        })),
    )
    .await?;
    rejected.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The quota window cannot be longer than runs are kept.",
    );
    let untouched = call(
        &router,
        request("PATCH", &path),
        Some(json!({"attentionTimeoutHours": 3})),
    )
    .await?;
    assert_eq!(untouched.status, StatusCode::OK);
    let mut expected = set.json;
    expected["attentionTimeoutHours"] = json!(3);
    assert_eq!(untouched.json, expected);

    let cleared = call(
        &router,
        request("PATCH", &path),
        Some(json!({
            "toolGateway": null,
            "limits": {"maxActiveRuns": 6, "maxActiveRunsPerTenant": null, "runQuota": null, "workflowCreditLimit": null}
        })),
    )
    .await?;
    assert_eq!(cleared.status, StatusCode::OK);
    expected["toolGateway"] = Value::Null;
    expected["limits"]["maxActiveRunsPerTenant"] = Value::Null;
    expected["limits"]["workflowCreditLimit"] = Value::Null;
    expected["limits"]["runQuota"] = Value::Null;
    assert_eq!(cleared.json, expected);

    let generation: i64 =
        query_scalar("SELECT gateway_registration_generation FROM application WHERE id = $1")
            .bind(fixture.app)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(generation, 3);
    Ok(())
}

#[tokio::test]
async fn patches_wait_for_admission_and_merge_after_taking_the_lock() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = format!("{ADMIN_PATH}/{}", fixture.app);
    let mut admission = fixture.pool.begin().await?;
    lock_application_for_admission(
        &mut admission,
        ApplicationId(fixture.app),
        AdmissionLock::Shared,
    )
    .await?;
    let gateway = json!({"name": "app_tools", "url": "https://gateway.example"});
    let mut first = Box::pin(call(
        &router,
        request("PATCH", &path),
        Some(json!({"toolGateway": gateway})),
    ));
    let mut second = Box::pin(call(
        &router,
        request("PATCH", &path),
        Some(json!({"attentionTimeoutHours": 18})),
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(150), async {
            tokio::select! {
                result = &mut first => result,
                result = &mut second => result,
            }
        })
        .await
        .is_err()
    );
    admission.commit().await?;
    let (first, second) =
        tokio::time::timeout(crate::DB_TIMEOUT, async { tokio::try_join!(first, second) })
            .await??;
    assert_eq!(first.status, StatusCode::OK);
    assert_eq!(second.status, StatusCode::OK);
    let detail = call(&router, request("GET", &path), None).await?;
    assert_eq!(detail.json["toolGateway"], gateway);
    assert_eq!(detail.json["attentionTimeoutHours"], 18);
    Ok(())
}

#[tokio::test]
async fn profile_access_is_idempotent_and_scoped() -> TestResult {
    let fixture = Fixture::new().await?;
    let target = Fixture::new().await?;
    let router = admin(&fixture);
    let path = format!("{ADMIN_PATH}/{}", target.app);
    let access = format!("{path}/profiles/{}", fixture.profile);
    for (method, allowed) in [("PUT", true), ("DELETE", false)] {
        let (first, second) = tokio::try_join!(
            call(&router, request(method, &access), None),
            call(&router, request(method, &access), None),
        )?;
        assert_eq!(first.status, StatusCode::NO_CONTENT);
        assert_eq!(second.status, StatusCode::NO_CONTENT);
        let detail = call(&router, request("GET", &path), None).await?;
        let profiles = detail.json["profileIds"].as_array().unwrap();
        assert_eq!(profiles.contains(&json!(fixture.profile)), allowed);
        assert!(profiles.contains(&json!(target.profile)));
    }
    let original = call(
        &router,
        request("GET", &format!("{ADMIN_PATH}/{}", fixture.app)),
        None,
    )
    .await?;
    assert_eq!(original.json["profileIds"], json!([fixture.profile]));
    for method in ["PUT", "DELETE"] {
        let missing = format!("{path}/profiles/missing-{}", Uuid::now_v7());
        call(&router, request(method, &missing), None)
            .await?
            .assert_error(
                StatusCode::NOT_FOUND,
                "not_found",
                "The profile was not found.",
            );
    }
    Ok(())
}

#[tokio::test]
async fn application_writes_reject_malformed_and_unknown_fields() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = format!("{ADMIN_PATH}/{}", fixture.app);
    let keys = format!("{path}/keys");
    let tool = format!("{path}/gateway/tools/not-a-uuid");
    for (method, route, payload, field) in [
        (
            "POST",
            ADMIN_PATH,
            r#"{"name":"not-created","extra":1}"#,
            Some("request"),
        ),
        ("POST", ADMIN_PATH, "{", None),
        (
            "POST",
            keys.as_str(),
            r#"{"label":"test","secret":"extra"}"#,
            Some("request"),
        ),
        (
            "PATCH",
            path.as_str(),
            r#"{"attentionTimeoutHours":3,"extra":1}"#,
            Some("request"),
        ),
        (
            "PATCH",
            path.as_str(),
            r#"{"toolGateway":{"name":"app","url":"https://example.com","extra":1}}"#,
            Some("toolGateway"),
        ),
        (
            "PATCH",
            path.as_str(),
            r#"{"limits":{"maxActiveRuns":3,"maxActiveRunsPerTenant":null}}"#,
            Some("limits.runQuota"),
        ),
        (
            "PATCH",
            path.as_str(),
            r#"{"retention":null}"#,
            Some("retention"),
        ),
        (
            "PATCH",
            path.as_str(),
            r#"{"attentionTimeoutHours":"secret-value"}"#,
            Some("attentionTimeoutHours"),
        ),
        ("PATCH", path.as_str(), "{}", Some("request")),
        ("PATCH", tool.as_str(), "{}", Some("request")),
    ] {
        let response = router
            .clone()
            .oneshot(
                request(method, route)
                    .header("content-type", "application/json")
                    .body(Body::from(payload))?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{payload}");
        let body: Value = serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
        assert_eq!(body["code"], "invalid_request");
        let message = match field {
            Some(field) => format!("The request is not valid: {field}."),
            None => "The request is not valid.".to_owned(),
        };
        assert_eq!(body["message"], message, "{payload}");
    }
    Ok(())
}

#[tokio::test]
async fn mcp_servers_are_registered_per_application() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = admin(&fixture);
    let root = format!("{ADMIN_PATH}/{}/mcp-servers", fixture.app);
    let body = json!({"name": "docs", "url": "https://mcp.example/mcp"});
    let created = call(&router, request("POST", &root), Some(body.clone())).await?;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.json);
    assert_eq!(created.json["toolCeiling"], json!({"mode": "all"}));
    assert_eq!(created.json["authModes"], json!(["caller_bearer"]));
    assert_eq!(
        created.json["allowWrites"], false,
        "writes are off until an operator allows them"
    );
    let server = created.json["id"].as_str().unwrap_or_default().to_owned();
    let path = format!("{root}/{server}");

    let taken = call(&router, request("POST", &root), Some(body)).await?;
    assert_eq!(taken.status, StatusCode::CONFLICT);
    let plain = json!({"name": "plain", "url": "http://mcp.example/mcp"});
    let refused = call(&router, request("POST", &root), Some(plain)).await?;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);

    let changes = json!({
        "enabled": false, "allowWrites": true,
        "toolCeiling": {"mode": "allowlist", "tools": ["search"]},
    });
    let patched = call(&router, request("PATCH", &path), Some(changes)).await?;
    assert_eq!(patched.status, StatusCode::OK);
    assert_eq!(patched.json["enabled"], false);
    assert_eq!(patched.json["allowWrites"], true);
    let listed = call(&router, request("GET", &root), None).await?;
    assert_eq!(listed.json["servers"].as_array().map(Vec::len), Some(1));

    let foreign = format!("{ADMIN_PATH}/{}/mcp-servers/{server}", other.app);
    for method in ["GET", "DELETE"] {
        let reply = call(&router, request(method, &foreign), None).await?;
        assert_eq!(reply.status, StatusCode::NOT_FOUND);
    }
    let deleted = call(&router, request("DELETE", &path), None).await?;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    let gone = call(&router, request("GET", &path), None).await?;
    assert_eq!(gone.status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn mcp_oauth_return_uris_and_settings_stay_with_their_application() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = admin(&fixture);
    let uris = format!("{ADMIN_PATH}/{}/mcp-oauth/return-uris", fixture.app);
    let body = json!({"uri": "https://app.example/connected"});
    let added = call(&router, request("POST", &uris), Some(body.clone())).await?;
    assert_eq!(added.status, StatusCode::CREATED, "{}", added.json);
    let again = call(&router, request("POST", &uris), Some(body)).await?;
    assert_eq!(again.json["id"], added.json["id"]);
    for uri in [
        "http://app.example/connected",
        "https://app.example/#x",
        "https://u@app.example/",
    ] {
        let refused = call(&router, request("POST", &uris), Some(json!({"uri": uri}))).await?;
        assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{uri}");
    }
    let listed = call(&router, request("GET", &uris), None).await?;
    assert_eq!(listed.json["returnUris"].as_array().map(Vec::len), Some(1));
    let id = added.json["id"].as_str().unwrap_or_default();
    let foreign = format!("{ADMIN_PATH}/{}/mcp-oauth/return-uris/{id}", other.app);
    let hidden = call(&router, request("DELETE", &foreign), None).await?;
    assert_eq!(hidden.status, StatusCode::NOT_FOUND);
    let deleted = call(&router, request("DELETE", &format!("{uris}/{id}")), None).await?;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);

    let root = format!("{ADMIN_PATH}/{}/mcp-servers", fixture.app);
    let server = json!({"name": "docs", "url": "https://mcp.example/mcp"});
    let created = call(&router, request("POST", &root), Some(server)).await?;
    let oauth = format!(
        "{root}/{}/oauth",
        created.json["id"].as_str().unwrap_or_default()
    );
    for method in ["GET", "DELETE"] {
        let reply = call(&router, request(method, &oauth), None).await?;
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{method}");
    }
    let unregistered = call(
        &router,
        request("PUT", &oauth),
        Some(json!({"clientSecret": "secret"})),
    )
    .await?;
    assert_eq!(
        unregistered.status,
        StatusCode::BAD_REQUEST,
        "{}",
        unregistered.json
    );
    Ok(())
}
