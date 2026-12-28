use chrono::DateTime;
use sha2::{Digest as _, Sha256};

use super::*;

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
            "rootDefaults":{"limits":{"maxDepth":3,"maxParallel":16,"executionMs":3_600_000,"wallMs":604_800_000,"humanWaitMs":604_800_000,"maxModelAttempts":1000,"maxModelTurns":1000},"maxChildren":1000,"maxDescendants":1000,"maxWorkflowCalls":16,"maxInvocations":1000,"maxInvocationAttempts":1000,"maxTasks":64,"maxMessages":256},
            "limits": {
                "maxActiveRuns": 4, "maxActiveRunsPerTenant": null, "maxInputWaitMs": 604_800_000, "maxRunMcpServers": 64,
                "maxActiveWorkflowRuns": 32, "maxQueuedRuns": 1000,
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
