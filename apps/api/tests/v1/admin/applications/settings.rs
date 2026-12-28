use axum::body::{Body, to_bytes};
use patina_store::sessions::{AdmissionLock, lock_application_for_admission};
use tower::ServiceExt as _;

use super::*;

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
                "maxRunMcpServers": 17, "maxActiveWorkflowRuns": 10, "runQuota": quota, "weight": 12
            }
        })),
    )
    .await?;
    assert_eq!(set.status, StatusCode::OK);
    assert_eq!(set.json["limits"]["maxActiveRunsPerTenant"], 2);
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
            "limits": {"maxActiveRuns": 6, "maxActiveRunsPerTenant": null, "runQuota": null}
        })),
    )
    .await?;
    assert_eq!(cleared.status, StatusCode::OK);
    expected["toolGateway"] = Value::Null;
    expected["limits"]["maxActiveRunsPerTenant"] = Value::Null;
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
async fn application_patch_rejects_execution_policy_setting() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    for value in [Value::Null, json!("root-ledger-v2"), json!("unsupported")] {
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
    let mut tx = f.pool.begin().await?;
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
    Ok(())
}

#[tokio::test]
async fn gateway_catalog_switch_rotates_once_and_rejects_stale_or_invalid_rules() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let app = format!("{ADMIN_PATH}/{}", f.app);
    let path = format!("{app}/gateway/catalog");
    let read = || call(&router, request("GET", &path), None);
    assert_eq!(read().await?.status, StatusCode::NOT_FOUND);
    let set = call(
        &router,
        request("PATCH", &app),
        Some(json!({"toolGateway":{"name":"records","url":"https://gateway.example"}})),
    )
    .await?;
    assert_eq!(set.status, StatusCode::OK);
    let initial = read().await?.json;
    assert_eq!(initial["policy"], json!({"mode":"static"}));
    assert_eq!(initial["recentRuns"], 0);
    let worker = patina_store::execution::WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60_000).await?;
    let mut tx = f.pool.begin().await?;
    sqlx::query("UPDATE worker_registration SET adapters=adapters #- '{patina,maintenanceWorkflowUserCatalogVersion}' WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&mut *tx).await?;
    tx.commit().await?;
    let mixed = read().await?.json;
    worker.heartbeat(&f.pool, 60_000).await?;
    assert_eq!(mixed["fleet"], "ready");
    assert_eq!(mixed["workflowFleet"], "incompatible");
    assert_eq!(read().await?.json["workflowFleet"], "ready");
    let version = || {
        query_scalar::<_, i64>(
            "SELECT gateway_registration_generation FROM application WHERE id=$1",
        )
        .bind(f.app)
        .fetch_one(&f.pool)
    };
    let first = version().await?;
    let put = |body| call(&router, request("PUT", &path), Some(body));
    for rules in [
        json!({"read":[{"prefix":""}]}),
        json!({"maxTools":129}),
        json!({"maxBytes":524_289}),
        json!({"maxDiscoveryMs":0}),
    ] {
        assert_eq!(put(json!({"expectedRevision":initial["revision"],"policy":{"mode":"perUser","rules":rules}})).await?.status,StatusCode::BAD_REQUEST);
    }
    let policy = json!({"mode":"perUser","rules":{"read":[{"prefix":"records."}],"deny":[{"exact":"records.private"}],"write":[],"maxTools":40,"maxBytes":8192,"maxDiscoveryMs":1000}});
    let body = json!({"expectedRevision":initial["revision"],"policy":policy});
    let saved = put(body.clone()).await?;
    assert_eq!(saved.status, StatusCode::OK);
    assert_eq!(read().await?.json["policy"], policy);
    assert_eq!(version().await?, first + 1);
    assert_eq!(put(body).await?.status, StatusCode::CONFLICT);
    let narrowed = put(
        json!({"expectedRevision":saved.json["revision"],"policy":{"mode":"perUser","rules":{}}}),
    )
    .await?;
    assert_eq!(version().await?, first + 1);
    let restored =
        put(json!({"expectedRevision":narrowed.json["revision"],"policy":{"mode":"static"}}))
            .await?;
    assert_eq!(restored.json["policy"], initial["policy"]);
    assert_eq!(version().await?, first + 2);
    Ok(())
}
