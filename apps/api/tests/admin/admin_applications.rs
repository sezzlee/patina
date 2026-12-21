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

#[path = "../../../../crates/store/tests/common/split_fleet.rs"]
mod split_fleet;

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
            "executionPolicyVersion":"root-ledger-v2","defaultExecutionPolicyVersion":"root-ledger-v2",
            "rootDefaults":{"limits":{"credit":1000,"maxDepth":3,"maxParallel":16,"executionMs":3_600_000,"wallMs":604_800_000,"humanWaitMs":604_800_000,"maxModelAttempts":1000,"maxModelTurns":1000},"serviceLimit":1_000_000,"serviceInputTokenRate":1,"serviceOutputTokenRate":2,"maxChildren":1000,"maxDescendants":1000,"maxWorkflowCalls":16,"maxInvocations":1000,"maxInvocationAttempts":1000,"maxTasks":64,"maxMessages":256},
            "limits": {
                "maxActiveRuns": 4, "maxActiveRunsPerTenant": null, "maxInputWaitMs": 604_800_000, "maxRunMcpServers": 64,
                "maxActiveWorkflowRuns": 32, "workflowCreditLimit": null, "maxQueuedRuns": 1000,
                "maxQueuedRunsPerTenant": null, "runQuota": null, "weight": 1
            },
            "retention": {"eventRetentionDays": 7, "runRetentionDays": 30},
            "attentionTimeoutHours": 24,
            "monthlyBudgetUsd": null,
            "toolGateway": null,
            "envelope": {
                "maxNativeTools": "full", "maxWebSearch": "live",
                "maxGatewayToolTimeoutSeconds": 3600, "allowSubscription": false,
                "allowApprovalForwarding": false, "gatewayOwnsWrites": true, "catalogManagement":false, "boxNetworkHosts": [],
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
    assert!(detail.json["settingsVersion"].is_string());
    expected_detail["settingsVersion"] = detail.json["settingsVersion"].clone();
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
async fn gateway_write_authority_round_trips_through_the_admin_envelope() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    let get = || call(&router, request("GET", &path), None);
    let mut envelope = get().await?.json["envelope"].clone();
    assert_eq!(envelope["gatewayOwnsWrites"], true);
    for enabled in [false, true] {
        let mut submitted = envelope.clone();
        if enabled {
            submitted
                .as_object_mut()
                .unwrap()
                .remove("gatewayOwnsWrites");
        } else {
            submitted["gatewayOwnsWrites"] = json!(false);
        }
        envelope["gatewayOwnsWrites"] = json!(enabled);
        let updated = call(
            &router,
            request("PATCH", &path),
            Some(json!({"envelope":submitted})),
        )
        .await?;
        assert_eq!(updated.status, StatusCode::OK, "{}", updated.json);
        assert_eq!(updated.json["envelope"], envelope);
        assert_eq!(get().await?.json["envelope"], envelope);
    }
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
                "maxRunMcpServers": 17, "maxActiveWorkflowRuns": 10, "workflowCreditLimit": 500, "runQuota": quota, "weight": 12
            }
        })),
    )
    .await?;
    assert_eq!(set.status, StatusCode::OK);
    assert_eq!(set.json["limits"]["maxActiveRunsPerTenant"], 2);
    assert_eq!(set.json["limits"]["workflowCreditLimit"], 500);
    assert_eq!(set.json["limits"]["maxRunMcpServers"], 17);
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

#[tokio::test]
async fn mcp_oauth_settings_expose_redirect_uri_for_rfc9207_and_per_issuer_servers() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let root = format!("{ADMIN_PATH}/{}/mcp-servers", fixture.app);
    let created = call(
        &router,
        request("POST", &root),
        Some(json!({"name": "docs", "url": "https://mcp.example/mcp"})),
    )
    .await?;
    let server_id: uuid::Uuid = created.json["id"].as_str().unwrap_or_default().parse()?;
    let oauth = format!("{root}/{server_id}/oauth");

    let legacy_issuer = "https://auth.example";
    let saved = patina_store::gateway::oauth::configure_server(
        &fixture.pool,
        patina_contracts::ApplicationId(fixture.app),
        server_id,
        &patina_store::gateway::oauth::OAuthTarget {
            issuer: legacy_issuer,
            resource: "https://mcp.example",
            scopes: &["read".to_owned()],
            issuer_in_callback: true,
        },
        &patina_store::gateway::oauth::OAuthClient::Preregistered {
            client_id: "c1",
            client_secret: Some("s1"),
            token_endpoint_auth_method:
                patina_tools::mcp::oauth::TokenEndpointAuthMethod::ClientSecretBasic,
        },
    )
    .await?;
    assert_eq!(saved, patina_store::gateway::oauth::OAuthWrite::Saved);
    let legacy_view = call(&router, request("GET", &oauth), None).await?;
    assert_eq!(legacy_view.status, StatusCode::OK, "{}", legacy_view.json);
    assert_eq!(legacy_view.json["hasClientSecret"], true);
    assert_eq!(legacy_view.json["issuerInCallback"], true);
    assert!(legacy_view.json.get("clientSecret").is_none());
    let expected_legacy = std::env::var("ROUTER_PUBLIC_URL")
        .ok()
        .map(|base| format!("{}/oauth/mcp/callback", base.trim_end_matches('/')));
    assert_eq!(
        legacy_view.json["redirectUri"].as_str().map(str::to_owned),
        expected_legacy
    );

    let no_iss_issuer = "https://no-iss.example";
    let saved = patina_store::gateway::oauth::configure_server(
        &fixture.pool,
        patina_contracts::ApplicationId(fixture.app),
        server_id,
        &patina_store::gateway::oauth::OAuthTarget {
            issuer: no_iss_issuer,
            resource: "https://mcp.example",
            scopes: &["read".to_owned()],
            issuer_in_callback: false,
        },
        &patina_store::gateway::oauth::OAuthClient::Preregistered {
            client_id: "c2",
            client_secret: Some("s2"),
            token_endpoint_auth_method:
                patina_tools::mcp::oauth::TokenEndpointAuthMethod::ClientSecretPost,
        },
    )
    .await?;
    assert_eq!(saved, patina_store::gateway::oauth::OAuthWrite::Saved);
    let per_issuer_view = call(&router, request("GET", &oauth), None).await?;
    assert_eq!(
        per_issuer_view.status,
        StatusCode::OK,
        "{}",
        per_issuer_view.json
    );
    let key = patina_tools::mcp::oauth::issuer_callback_key(
        &patina_tools::mcp::oauth::Issuer::parse(no_iss_issuer)?,
    );
    let expected_per_issuer = std::env::var("ROUTER_PUBLIC_URL")
        .ok()
        .map(|base| format!("{}/oauth/mcp/callback/{key}", base.trim_end_matches('/')));
    assert_eq!(
        per_issuer_view.json["redirectUri"]
            .as_str()
            .map(str::to_owned),
        expected_per_issuer
    );
    assert_eq!(per_issuer_view.json["issuerInCallback"], false);
    let disabled = call(
        &router,
        request("PATCH", &format!("{root}/{server_id}")),
        Some(json!({"authModes": ["none"]})),
    )
    .await?;
    assert_eq!(disabled.status, StatusCode::OK);
    assert_eq!(disabled.json["oauthConfigured"], true);
    let removed = call(&router, request("DELETE", &oauth), None).await?;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    let missing = call(&router, request("GET", &oauth), None).await?;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn operator_can_publish_when_application_management_is_disabled() -> TestResult {
    let f = Fixture::new().await?;
    let body = json!({"name":"notes","displayName":"Notes","body":{"kind":"agent","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}}});
    let forbidden = call(
        &f.router,
        f.request("POST", "/v1/catalog")
            .header("idempotency-key", "new"),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(forbidden.status, StatusCode::FORBIDDEN);
    let path = format!("{ADMIN_PATH}/{}/catalog", f.app);
    let check = json!({"body":body["body"]});
    let result = call(
        &admin(&f),
        request("POST", &format!("{path}/validate")),
        Some(check.clone()),
    )
    .await?;
    assert_eq!(result.status, StatusCode::OK);
    assert_eq!(result.json["valid"], true);
    assert_eq!(
        call(
            &f.router,
            f.request("POST", "/v1/catalog/validate"),
            Some(check)
        )
        .await?
        .json,
        result.json
    );
    let response = call(
        &admin(&f),
        request("POST", &path).header("idempotency-key", "new"),
        Some(body),
    )
    .await?;
    assert_eq!(
        response.json["publishedBy"], "operator",
        "{}",
        response.json
    );
    let id = response.id("entryId");
    let version = call(
        &f.router,
        f.request("GET", &format!("/v1/catalog/{id}/versions/1")),
        None,
    )
    .await?;
    assert_eq!(version.json, response.json);
    let archived = call(&admin(&f), request("DELETE", &format!("{path}/{id}")), None).await?;
    assert_eq!(archived.status, StatusCode::NO_CONTENT);
    Ok(())
}

#[tokio::test]
async fn only_the_panel_can_roll_back_when_application_publishing_is_disabled() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let base = format!("{ADMIN_PATH}/{}/catalog", f.app);
    let body = |value: i32| {
        json!({"kind":"workflow","definition":{
            "formatVersion":1,"inputSchema":{},"outputSchema":{},
            "root":{"kind":"value","id":"answer","value":{"kind":"literal","value":value}}
        }})
    };
    let first = call(
        &router,
        request("POST", &base).header("idempotency-key", "one"),
        Some(json!({"name":"quote","displayName":"Quote","body":body(1)})),
    )
    .await?;
    let id = first.id("entryId");
    let second = call(
        &router,
        request("POST", &format!("{base}/{id}/versions")).header("idempotency-key", "two"),
        Some(json!({"body":body(2)})),
    )
    .await?;
    assert_eq!(second.status, StatusCode::OK);
    let restore = json!({"sourceVersion":1,"expectedLatestVersion":2,"expectedSourceDigest":first.json["digest"]});
    let denied = call(
        &router,
        f.request("POST", &format!("/v1/catalog/{id}/rollback"))
            .header("idempotency-key", "restore"),
        Some(restore.clone()),
    )
    .await?;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    assert_eq!(denied.json["code"], "forbidden");
    let result = call(
        &router,
        request("POST", &format!("{base}/{id}/rollback")).header("idempotency-key", "restore"),
        Some(restore),
    )
    .await?;
    assert_eq!(result.status, StatusCode::OK, "{}", result.json);
    assert_eq!(result.json["version"]["publishedBy"], "operator");
    assert_eq!(result.json["version"]["body"], body(1));
    assert_eq!(result.json["version"]["version"], 3);
    assert_eq!(result.json["receipt"]["previousVersion"], 2);
    Ok(())
}

#[tokio::test]
async fn catalog_refuses_unenforceable_token_minimum() -> TestResult {
    unsupported_definition("apikey:test", Some(1)).await
}
#[tokio::test]
async fn catalog_refuses_subscription_token_cap() -> TestResult {
    unsupported_definition("chatgpt:test", Some(32)).await
}
#[tokio::test]
async fn catalog_refuses_unsupported_step_schema() -> TestResult {
    unsupported_definition("apikey:test", None).await
}
async fn unsupported_definition(credential: &str, tokens: Option<u32>) -> TestResult {
    let f = Fixture::new().await?;
    sqlx::query("UPDATE application SET catalog_management=true WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE profile_revision SET credential_ref=$2, capabilities=jsonb_set(capabilities,'{structuredOutput}','false') WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile).bind(credential).execute(&f.pool).await?;
    let mut agent = json!({"formatVersion":1,"profile":{"id":f.profile,"revision":1}});
    let (body, pointer) = if let Some(n) = tokens {
        agent["limits"] = json!({"maxOutputTokens":n});
        (
            json!({"kind":"agent","definition":agent}),
            "/definition/limits/maxOutputTokens",
        )
    } else {
        (
            json!({"kind":"workflow","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"a","prompt":["go"],"agent":{"type":"inline","definition":agent},"outputSchema":{"type":"object"}}}}),
            "/definition/root/outputSchema",
        )
    };
    let path = format!("{ADMIN_PATH}/{}/catalog", f.app);
    let check = json!({"body":body});
    let app = call(
        &f.router,
        f.request("POST", "/v1/catalog/validate"),
        Some(check.clone()),
    )
    .await?;
    let operator = call(
        &admin(&f),
        request("POST", &format!("{path}/validate")),
        Some(check),
    )
    .await?;
    assert_eq!(app.json, operator.json);
    assert_eq!(app.json["valid"], false);
    assert_eq!(app.json["issues"][0]["path"], pointer);
    let publish = json!({"body":body,"name":"draft","displayName":"Draft"});
    for response in [
        call(
            &admin(&f),
            request("POST", &path).header("idempotency-key", "admin"),
            Some(publish.clone()),
        )
        .await?,
        call(
            &f.router,
            f.request("POST", "/v1/catalog")
                .header("idempotency-key", "app"),
            Some(publish),
        )
        .await?,
        if tokens.is_some() {
            f.agent(agent).await?
        } else {
            let deadline = (chrono::Utc::now() + chrono::TimeDelta::hours(1))
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
            call(&f.router,f.request("POST","/v1/workflows").header("idempotency-key","inline"),
            Some(json!({"definition":{"type":"inline","definition":body["definition"]},"limits":{"maxInvocations":1,"maxParallel":1},"deadlineAt":deadline}))).await?
        },
    ] {
        assert_eq!(
            response.json["code"], "unsupported_capability",
            "{}",
            response.json
        );
    }
    Ok(())
}

#[tokio::test]
async fn changing_workflow_credit_preserves_tenant_queue_until_explicit_null() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    let save = |body| call(&router, request("PATCH", &path), Some(body));
    let mut body = json!({"limits":{"maxActiveRuns":4,"maxActiveRunsPerTenant":null,"runQuota":null,"maxQueuedRunsPerTenant":2}});
    assert_eq!(save(body.clone()).await?.status, StatusCode::OK);
    body["limits"]
        .as_object_mut()
        .unwrap()
        .remove("maxQueuedRunsPerTenant");
    body["limits"]["workflowCreditLimit"] = json!(500);
    let updated = save(body.clone()).await?;
    assert_eq!(updated.json["limits"]["maxQueuedRunsPerTenant"], 2);
    for key in ["one", "two"] {
        let session = f.new_session().await?;
        assert_eq!(
            f.submit(session.id("id"), key, "", crate::prompt("hello"))
                .await?
                .status,
            StatusCode::ACCEPTED
        );
    }
    let third = f.new_session().await?;
    let submit = || f.submit(third.id("id"), "three", "", crate::prompt("hello"));
    let blocked = submit().await?;
    assert_eq!(blocked.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(blocked.json["code"], "capacity_exceeded");
    body["limits"]["maxQueuedRunsPerTenant"] = Value::Null;
    assert_eq!(save(body).await?.status, StatusCode::OK);
    assert_eq!(submit().await?.status, StatusCode::ACCEPTED);
    Ok(())
}

#[tokio::test]
async fn stale_settings_cannot_restore_an_old_credit_limit() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    let save = |body| call(&router, request("PATCH", &path), Some(body));
    let limits = |credits| json!({"limits":{"maxActiveRuns":4,"maxActiveRunsPerTenant":null,"runQuota":null,"workflowCreditLimit":credits}});
    assert_eq!(save(limits(500)).await?.status, StatusCode::OK);
    let read = || call(&router, request("GET", &path), None);
    let opened = read().await?;
    let mut edit = limits(500);
    edit["limits"]["maxActiveRuns"] = json!(5);
    edit["expectedSettingsVersion"] = opened.json["settingsVersion"].clone();
    assert_eq!(save(limits(100)).await?.status, StatusCode::OK);
    let stale = save(edit.clone()).await?;
    assert_eq!(stale.status, StatusCode::CONFLICT, "{}", stale.json);
    assert_eq!(stale.json["code"], "conflict");
    let fresh = read().await?;
    assert_eq!(fresh.json["limits"]["workflowCreditLimit"], 100);
    edit["expectedSettingsVersion"] = fresh.json["settingsVersion"].clone();
    assert_eq!(save(edit).await?.status, StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn invalid_catalog_and_team_parameters_return_protocol_errors() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    for suffix in [
        "/quote",
        "?kind=bad",
        "/bad/versions/1",
        &format!("/{}/versions/oops", Uuid::now_v7()),
    ] {
        for req in [
            request("GET", &format!("{ADMIN_PATH}/{}/catalog{suffix}", f.app)),
            f.request("GET", &format!("/v1/catalog{suffix}")),
        ] {
            let reply = call(&router, req, None).await?;
            assert_eq!(reply.status, StatusCode::BAD_REQUEST);
            assert_eq!(reply.json["code"], "invalid_request");
            assert_eq!(
                reply.json["requestId"],
                reply.headers["x-request-id"].to_str()?
            );
        }
    }
    for (method, route) in [("GET", "files"), ("DELETE", "members"), ("GET", "shares")] {
        let reply = call(
            &router,
            f.request(method, &format!("/v1/teams/{}/{route}/bad", Uuid::now_v7())),
            None,
        )
        .await?;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST);
        assert_eq!(reply.json["code"], "invalid_request");
        assert_eq!(
            reply.json["requestId"],
            reply.headers["x-request-id"].to_str()?
        );
    }
    Ok(())
}

#[tokio::test]
async fn contract_errors_for_oversized_publications_match_both_routers() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let large = json!({"data":"x".repeat(1024*1024)});
    for (spec, base, route) in [
        (
            include_str!("../../../../openapi.json"),
            "/v1/catalog".to_owned(),
            "/v1/catalog",
        ),
        (
            include_str!("../../../../openapi.admin.json"),
            format!("{ADMIN_PATH}/{}/catalog", f.app),
            "/admin/v1/applications/{application_id}/catalog",
        ),
    ] {
        let doc: Value = serde_json::from_str(spec)?;
        for suffix in ["", "/{id}/versions", "/{id}/rollback"] {
            let path = format!(
                "{base}{}",
                suffix.replace("{id}", &Uuid::now_v7().to_string())
            );
            let req = if base.starts_with("/v1/") {
                f.request("POST", &path)
            } else {
                request("POST", &path)
            };
            let reply = call(
                &router,
                req.header("idempotency-key", "large"),
                Some(large.clone()),
            )
            .await?;
            assert_eq!(reply.status, StatusCode::PAYLOAD_TOO_LARGE);
            assert_eq!(reply.json["code"], "invalid_request");
            let item = &doc["paths"][format!("{route}{suffix}")];
            crate::assert_error_schema(&item["post"], reply.status);
            assert!(item["get"]["responses"].get("409").is_none());
        }
        let entry = &doc["paths"][format!("{route}/{{id}}")]["get"];
        let id = entry["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["name"] == "id")
            .unwrap();
        assert_eq!(id["schema"]["format"], "uuid");
        assert!(entry["responses"].get("409").is_none());
    }
    Ok(())
}

#[tokio::test]
async fn execution_policy_cannot_be_cleared_or_downgraded() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    for value in [
        json!("legacy-v1"),
        json!("harness-v2"),
        json!("harness-v3"),
        Value::Null,
        json!("unsupported"),
        json!("root-ledger-v1"),
    ] {
        let result = call(
            &router,
            request("PATCH", &path),
            Some(json!({"executionPolicyVersion":value})),
        )
        .await?;
        assert_eq!(result.status, StatusCode::BAD_REQUEST);
    }
    Ok(())
}

#[tokio::test]
async fn monthly_budget_is_positive_optional_and_protected_by_settings_version() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = format!("{ADMIN_PATH}/{}", fixture.app);
    let save = |body| call(&router, request("PATCH", &path), Some(body));
    let opened = call(&router, request("GET", &path), None).await?;
    for invalid in ["0.00", "-1", "1e3", "1.0000000001"] {
        let result = save(json!({"monthlyBudgetUsd":invalid})).await?;
        assert_eq!(result.status, StatusCode::BAD_REQUEST, "{}", result.json);
        assert_eq!(result.json["code"], "invalid_request");
    }
    let set = save(json!({"monthlyBudgetUsd":"12.25"})).await?;
    assert_eq!(set.status, StatusCode::OK, "{}", set.json);
    assert_eq!(set.json["monthlyBudgetUsd"], "12.25");
    let stale = save(
        json!({"monthlyBudgetUsd":null,"expectedSettingsVersion":opened.json["settingsVersion"]}),
    )
    .await?;
    assert_eq!(stale.status, StatusCode::CONFLICT);
    let keep = save(json!({"attentionTimeoutHours":36})).await?;
    assert_eq!(keep.json["monthlyBudgetUsd"], "12.25");
    let cleared = save(json!({"monthlyBudgetUsd":null})).await?;
    assert_eq!(cleared.status, StatusCode::OK);
    let saved = call(&router, request("GET", &path), None).await?;
    assert_eq!(saved.json.get("monthlyBudgetUsd"), Some(&Value::Null));
    Ok(())
}

#[tokio::test]
async fn requires_ready_fleet_and_exposes_only_scoped_resources() -> TestResult {
    use patina_store::execution::WorkerRegistration;
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60000).await?;
    let mut tx = split_fleet::registration(&f.pool, f.app).await?;
    sqlx::query("UPDATE worker_registration SET adapters=adapters #- '{patina,maintenanceLedgerFormats}',draining=true WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&mut *tx).await?;
    tx.commit().await?;
    let settings = json!({
        "executionPolicyVersion":"root-ledger-v2",
        "rootDefaults":{
            "limits":{"maxDepth":0,"maxParallel":1,"executionMs":60000,"wallMs":120_000,
                      "maxModelAttempts":4,"maxModelTurns":3},
            "serviceLimit":500,"serviceInputTokenRate":1,"serviceOutputTokenRate":2
        }
    });
    assert_eq!(
        call(&router, request("PATCH", &path), Some(settings.clone()))
            .await?
            .status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let mut strict = settings.clone();
    strict["executionPolicyVersion"] = json!("root-ledger-v2");
    strict["rootDefaults"]["limits"]
        .as_object_mut()
        .ok_or("missing root limits")?
        .remove("maxDepth");
    assert_eq!(
        call(&router, request("PATCH", &path), Some(strict.clone()))
            .await?
            .status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let report = call(
        &router,
        request("GET", "/admin/v1/execution-readiness"),
        None,
    )
    .await?;
    assert_eq!(report.status, StatusCode::OK, "{}", report.json);
    assert_eq!(report.json["fleetReady"], false);
    assert!(
        report.json["applications"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["applicationId"] == f.app.to_string()
                && !a["blockers"].as_array().unwrap().is_empty())
    );
    let session = f.new_session().await?;
    let rejected = f
        .submit(
            session.id("id"),
            "blocked",
            "",
            json!({"input":{"kind":"text","text":"hello"}}),
        )
        .await?;
    assert_eq!(rejected.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(rejected.json["code"], "unavailable");
    worker.heartbeat(&f.pool, 60000).await?;
    let changed = call(&router, request("PATCH", &path), Some(settings)).await?;
    assert_eq!(changed.status, StatusCode::OK, "{}", changed.json);
    sqlx::query("UPDATE application SET execution_policy_version='root-ledger-v1' WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    check_legacy_ledger_run(&f, &router, &path).await?;
    check_strict_activation(&f, &router, &path, strict).await?;
    worker.expire(&f.pool).await?;
    Ok(())
}

async fn check_legacy_ledger_run(f: &Fixture, router: &Router, path: &str) -> TestResult {
    let session = f.new_session().await?;
    let mut body = json!({"input":{"kind":"text","text":"hello"},"resourceLimits":{"maxModelAttempts":2,"maxModelTurns":8,"credit":200}});
    let accepted = f.submit(session.id("id"), "test", "", body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    let run = accepted.id("runId");
    assert_eq!(accepted.json["executionRootId"], run);
    assert_eq!(accepted.json["effectiveResourceLimits"]["maxModelTurns"], 3);
    assert_eq!(
        accepted.json["resources"]["credit"]["mode"],
        "service_funded"
    );
    let uri = format!("/v1/executions/{run}/resources?nodeId={run}");
    let snapshot = call(&f.router, f.request("GET", &uri), None).await?;
    assert_eq!(snapshot.headers["cache-control"], "no-store");
    assert_eq!(snapshot.json["resources"]["credit"]["rootReserved"], 200);
    assert_eq!(
        snapshot.json["resources"]["work"]["remainingModelAttempts"],
        2
    );
    assert_ledger_scope(f, run, &uri).await?;
    let detail = call(
        router,
        request("GET", &format!("/admin/v1/runs/{run}")),
        None,
    )
    .await?;
    assert_eq!(detail.json["ledger"]["executionNodeId"], run);
    assert!(detail.json.get("authority").is_none());
    assert_ledger_expiry(f, run).await?;
    assert_ledger_coordination(f, false).await?;
    body["resourceLimits"]["credit"] = json!(100);
    assert_eq!(
        f.submit(session.id("id"), "test", "", body).await?.status,
        StatusCode::CONFLICT
    );
    assert_eq!(
        call(
            router,
            request("PATCH", path),
            Some(json!({"executionPolicyVersion":"root-ledger-v2"}))
        )
        .await?
        .status,
        StatusCode::OK
    );
    assert_eq!(
        call(&f.router, f.request("GET", &uri), None).await?.status,
        StatusCode::OK
    );
    Ok(())
}

async fn check_strict_activation(
    f: &Fixture,
    router: &axum::Router,
    path: &str,
    mut settings: serde_json::Value,
) -> TestResult {
    let enabled = call(router, request("PATCH", path), Some(settings.clone())).await?;
    assert_eq!(enabled.status, StatusCode::OK, "{}", enabled.json);
    settings["rootDefaults"]["limits"]["maxDepth"] = json!(4);
    assert!(
        call(router, request("PATCH", path), Some(settings))
            .await?
            .status
            .is_client_error()
    );
    sqlx::query("UPDATE profile_revision SET credential_ref=NULL WHERE profile_id=$1")
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
    assert_ledger_coordination(f, true).await?;
    for (agent, model, source) in [
        (json!({}), "fixture", "profile"),
        (json!({"model":"other"}), "other", "definition"),
    ] {
        let session = f.agent(agent).await?;
        let accepted = f
            .submit(
                session.id("id"),
                source,
                "",
                json!({"input":{"kind":"text","text":"hello"}}),
            )
            .await?;
        assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
        assert_eq!(accepted.json["effectiveResourceLimits"]["maxDepth"], 3);
        let detail = call(
            router,
            request("GET", &format!("/admin/v1/runs/{}", accepted.id("runId"))),
            None,
        )
        .await?;
        assert_eq!(
            detail.json["authority"],
            json!({"formatVersion":2,"ancestors":[],"model":model,"modelSource":source,"amendOwnPlan":false})
        );
    }
    Ok(())
}

async fn assert_ledger_expiry(f: &Fixture, id: &str) -> TestResult {
    let run = Uuid::parse_str(id)?;
    sqlx::query("UPDATE execution_root SET execution_used_us=execution_limit_us WHERE (application_id,id)=($1,$2)").bind(f.app).bind(run).execute(&f.pool).await?;
    patina_store::execution::recover_expired_runs(&f.pool, Some(ApplicationId(f.app))).await?;
    let status = call(
        &f.router,
        f.request("GET", &format!("/v1/runs/{run}")),
        None,
    )
    .await?;
    assert_eq!(status.json["failure"]["code"], "resource_exhausted");
    assert_eq!(status.json["exhaustion"]["dimension"], "execution");
    assert_eq!(status.json["resources"]["credit"]["returned"], 200);
    assert_eq!(
        query_scalar::<_, i64>(
            "SELECT count(*) FROM credit_reservation WHERE (application_id,run_id)=($1,$2)"
        )
        .bind(f.app)
        .bind(run)
        .fetch_one(&f.pool)
        .await?,
        0
    );
    Ok(())
}

async fn assert_ledger_coordination(f: &Fixture, shared: bool) -> TestResult {
    let member = |name: &str| {
        json!({
            "name":name,
            "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
            "send":true,"wake":true,"assign":false
        })
    };
    let team = call(
        &f.router,
        f.request("POST","/v1/teams"),
        Some(json!({
            "members":[member("lead"),member("editor")],
            "limits":{"maxMessages":4,"maxParallel":2,"maxTasks":3,"maxTurns":8,"durationMs":750,"credits":5000}
        })),
    ).await?;
    if shared {
        assert_eq!(team.status, StatusCode::OK, "{}", team.json);
        let session = team.json["members"][0]["sessionId"]
            .as_str()
            .ok_or("missing member")?;
        let accepted = f
            .submit(
                session,
                "team",
                "",
                json!({"input":{"kind":"text","text":"hello"}}),
            )
            .await?;
        assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
        let root = accepted.id("runId");
        assert_eq!(accepted.json["executionRootId"], root);
        let uri = format!("/v1/executions/{root}/resources");
        let snapshot = call(&f.router, f.request("GET", &uri), None).await?;
        assert_eq!(snapshot.json["counters"]["tasks"]["ceiling"], 3);
        assert_eq!(snapshot.json["counters"]["messages"]["ceiling"], 4);
        assert_eq!(snapshot.json["effectiveResourceLimits"]["executionMs"], 750);
        assert_eq!(snapshot.json["resources"]["credit"]["rootReserved"], 500);
        assert_ledger_scope(f, root, &uri).await?;
    } else {
        assert_eq!(
            team.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            team.json
        );
        assert_eq!(team.json["code"], "unsupported_capability");
    }

    sqlx::query(
        "UPDATE profile_revision SET settings=jsonb_set(settings,'{delegate}','true')
                 WHERE profile_id=$1 AND revision=1",
    )
    .bind(&f.profile)
    .execute(&f.pool)
    .await?;
    let session = f.new_session().await?;
    let response = f
        .submit(
            session.id("id"),
            "delegate",
            "",
            json!({"input":{"kind":"text","text":"hello"}}),
        )
        .await?;
    if shared {
        assert_eq!(response.status, StatusCode::ACCEPTED, "{}", response.json);
        let version: i16 = query_scalar(
            "SELECT ledger_format FROM execution_root WHERE application_id=$1 AND id=$2",
        )
        .bind(f.app)
        .bind(Uuid::parse_str(response.id("runId"))?)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(version, 2);
    } else {
        assert_eq!(
            response.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            response.json
        );
        assert_eq!(response.json["code"], "unsupported_capability");
        assert_eq!(
            query_scalar::<_, i64>("SELECT count(*) FROM execution_root WHERE application_id=$1")
                .bind(f.app)
                .fetch_one(&f.pool)
                .await?,
            1
        );
    }
    sqlx::query("UPDATE profile_revision SET settings=settings-'delegate' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
    Ok(())
}

async fn assert_ledger_scope(f: &Fixture, run: &str, uri: &str) -> TestResult {
    let other = format!("/v1/executions/{run}/resources?nodeId={}", Uuid::now_v7());
    assert_eq!(
        call(&f.router, f.request("GET", &other), None)
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    let (_, other_key) = super::super::application(&f.pool).await?;
    for (key, tenant, actor) in [
        (&f.key, super::super::TENANT, "other"),
        (&f.key, "other", super::super::ACTOR),
        (&other_key, super::super::TENANT, super::super::ACTOR),
    ] {
        let lookup = Request::get(uri)
            .header("authorization", format!("Bearer {key}"))
            .header("patina-tenant", tenant)
            .header("patina-actor", actor);
        assert_eq!(
            call(&f.router, lookup, None).await?.status,
            StatusCode::NOT_FOUND
        );
    }
    Ok(())
}

#[tokio::test]
async fn root_settings_pin_each_counter_and_report_configuration_errors() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    let original = call(&router, request("GET", &path), None).await?;
    let mut defaults = original.json["rootDefaults"].clone();
    let submit = async || -> TestResult<Uuid> {
        let session = f.new_session().await?;
        let r = f
            .submit(
                session.id("id"),
                "pin",
                "",
                json!({"input":{"kind":"text","text":"hi"}}),
            )
            .await?;
        assert_eq!(r.status, StatusCode::ACCEPTED, "{}", r.json);
        Ok(r.id("runId").parse()?)
    };
    let first = submit().await?;
    let fields = [
        "maxChildren",
        "maxDescendants",
        "maxWorkflowCalls",
        "maxInvocations",
        "maxInvocationAttempts",
        "maxTasks",
        "maxMessages",
    ];
    for (i, k) in fields.iter().enumerate() {
        defaults[k] = json!(-1);
        assert_eq!(
            call(
                &router,
                request("PATCH", &path),
                Some(json!({"rootDefaults":defaults}))
            )
            .await?
            .status,
            StatusCode::BAD_REQUEST
        );
        defaults[k] = json!(i);
    }
    let changed = call(
        &router,
        request("PATCH", &path),
        Some(json!({"rootDefaults":defaults})),
    )
    .await?;
    assert_eq!(changed.json["rootDefaults"], defaults);
    let second = submit().await?;
    for (id, expected) in [
        (first, vec![1000, 1000, 1000, 1000, 256, 64, 16]),
        (second, vec![0, 1, 4, 3, 6, 5, 2]),
    ] {
        let limits:Vec<i64>=query_scalar("SELECT ceiling FROM execution_counter WHERE application_id=$1 AND root_id=$2 AND node_id=$2 ORDER BY dimension").bind(f.app).bind(id).fetch_all(&f.pool).await?;
        assert_eq!(limits, expected);
    }
    sqlx::query("UPDATE application SET root_service_limit=NULL,service_input_token_rate=NULL,service_output_token_rate=NULL,root_max_model_turns=NULL WHERE id=$1").bind(f.app).execute(&f.pool).await?;
    sqlx::query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
        .bind(&f.profile)
        .bind(json!({"delegate":true,"callModels":["other"]}))
        .execute(&f.pool)
        .await?;
    let report = call(
        &router,
        request("GET", "/admin/v1/execution-readiness"),
        None,
    )
    .await?;
    let problems = report.json["applications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["applicationId"] == f.app.to_string())
        .unwrap()["blockers"]
        .to_string();
    for required in ["rootDefaults", "funding", "settings.callModels"] {
        assert!(problems.contains(required), "{problems}");
    }
    let session = f.new_session().await?;
    let denied = f
        .submit(
            session.id("id"),
            "refuse",
            "",
            json!({"input":{"kind":"text","text":"hi"}}),
        )
        .await?;
    assert_eq!(denied.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(denied.json["code"], "unavailable");
    Ok(())
}

#[tokio::test]
async fn split_profile_readiness_reports_blockers_without_refusing_saves() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let worker = patina_store::execution::WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 120_000).await?;
    let mut tx = split_fleet::registration(&f.pool, f.app).await?;
    sqlx::query("UPDATE worker_registration SET adapters=adapters #- '{patina,splitVersion}' WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&mut *tx).await?;
    tx.commit().await?;
    let saved = call(&router,request("POST",&format!("/admin/v1/profiles/{}/revisions", f.profile)),
        Some(json!({
            "displayName":"Split","adapterKind":"agent","adapter":"patina",
            "capabilities":{"textStreaming":true,"tools":true,"approvals":false,"structuredOutput":false},
            "settings":{"model":"fixture","split":true},
            "limits":{"deadlineMs":60000,"maxOutputTokens":128}
        }))).await?;
    assert_eq!(saved.status, StatusCode::CREATED, "{}", saved.json);
    assert_eq!(saved.json["settings"]["split"], true);
    for blocked in [true, false] {
        let report = call(
            &router,
            request("GET", "/admin/v1/execution-readiness"),
            None,
        )
        .await?;
        assert_eq!(report.status, StatusCode::OK);
        assert_eq!(report.json["fleetReady"], true);
        let app = report.json["applications"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["applicationId"] == f.app.to_string())
            .unwrap();
        assert_eq!(
            app["blockers"].to_string().contains("settings.split"),
            blocked
        );
        worker.heartbeat(&f.pool, 120_000).await?;
    }
    worker.expire(&f.pool).await?;
    Ok(())
}
