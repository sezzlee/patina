use super::*;

#[tokio::test]
async fn control_auth_and_idempotent_delete() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let body = control_body();
    assert_eq!(control.call("GET", "/v1/health", false, "").await.0, 401);
    assert_eq!(
        control
            .call("POST", "/v1/leases", false, &body.to_string())
            .await
            .0,
        401
    );
    for auth in [
        "Authorization: Bearer test-launcher-authorization-secreu\r\n".to_owned(),
        format!("Authorization: Bearer {TOKEN}\r\nAuthorization: Bearer {TOKEN}\r\n"),
    ] {
        let mut stream = control.send("GET", "/v1/health", &auth, "").await;
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 401 "));
    }
    let (status, result) = control
        .call("POST", "/v1/leases", true, &body.to_string())
        .await;
    assert_eq!(status, 201);
    let created: Value = serde_json::from_str(&result).unwrap();
    let identity: LeaseIdentity = serde_json::from_value(created["identity"].clone()).unwrap();
    let reference: Uuid = serde_json::from_value(created["attachment"].clone()).unwrap();
    let _: LeaseToken = serde_json::from_value(created["execution_token"].clone()).unwrap();
    assert_eq!(json!(identity.application_id), body["application_id"]);
    assert_eq!(json!(identity.run_id), body["run_id"]);
    assert_eq!(json!(identity.fence), body["fence"]);
    assert_ne!(identity.lease_id, reference);
    let (status, health) = control.call("GET", "/v1/health", true, "").await;
    assert_eq!(status, 200);
    let health: Value = serde_json::from_str(&health).unwrap();
    assert_eq!(
        health["launcher_incarnation"],
        json!(identity.launcher_incarnation)
    );
    assert_eq!(health["reserved_slots"], 1);
    assert_eq!(health["quarantined_slots"], 0);
    assert_eq!(health["free_slots"], 1);
    assert_eq!(health["renewable"], true);
    assert_eq!(health["free_cpu_millis"], 1000);
    assert_eq!(health["free_memory_mib"], 1024);
    assert_eq!(health["max_lifetime_ms"], 10_000);
    assert_eq!(health["named_network"], false);
    let path = format!("/v1/leases/{}", identity.lease_id);
    assert_eq!(control.call("DELETE", &path, false, "").await.0, 401);
    assert_eq!(control.call("DELETE", &path, true, "").await.0, 204);
    wait_for_slots(&leases, 0, 0).await;
    let (status, health) = control.call("GET", "/v1/health", true, "").await;
    assert_eq!(status, 200);
    let health: Value = serde_json::from_str(&health).unwrap();
    assert_eq!(health["free_slots"], 2);
    assert_eq!(health["free_cpu_millis"], 2000);
    assert_eq!(health["free_memory_mib"], 2048);
    assert_eq!(control.call("DELETE", &path, true, "").await.0, 204);
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn control_honors_caller_lease_id_for_cleanup_after_an_ambiguous_create() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let id = Uuid::now_v7();
    let auth = format!("Authorization: Bearer {TOKEN}\r\nx-patina-lease-id: {id}\r\n");
    let body = control_body().to_string();
    let mut stream = control.send("POST", "/v1/leases", &auth, &body).await;
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 201 "));
    let created: CreatedLease = serde_json::from_str(body).unwrap();
    assert_eq!(created.identity.lease_id, id);
    assert_eq!(
        control
            .call("DELETE", &format!("/v1/leases/{id}"), true, "")
            .await
            .0,
        204,
    );
    wait_for_slots(&leases, 0, 0).await;
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn control_rejects_invalid_schema_resource_limits_and_oversized_bodies() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    for (key, value) in [
        ("application_id", json!(Uuid::nil())),
        ("run_id", json!("invalid")),
        ("fence", json!(0)),
        (
            "template_digest",
            json!(format!("sha256:{}", "a".repeat(64))),
        ),
        ("template_digest", json!("latest")),
        ("cpu_millis", json!(0)),
        ("cpu_millis", json!(2001)),
        ("cpu_millis", json!(2.5)),
        ("memory_mib", json!(2049)),
        ("lifetime_ms", json!(10_001)),
        ("remaining_deadline_ms", json!(0)),
        ("extra", json!(true)),
    ] {
        let mut body = control_body();
        body[key] = value;
        assert_eq!(
            control
                .call("POST", "/v1/leases", true, &body.to_string())
                .await
                .0,
            400,
            "{key}"
        );
    }
    let mut missing = control_body();
    missing.as_object_mut().unwrap().remove("fence");
    assert_eq!(
        control
            .call("POST", "/v1/leases", true, &missing.to_string())
            .await
            .0,
        400
    );
    assert_eq!(
        control
            .call(
                "POST",
                "/v1/leases",
                true,
                &" ".repeat(control::MAX_REQUEST_BYTES + 1),
            )
            .await
            .0,
        413
    );
    let mut stream = UnixStream::connect(&control.path).await.unwrap();
    stream.write_all(format!(
        "POST /v1/leases HTTP/1.1\r\nHost: launcher\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        control::MAX_REQUEST_BYTES + 1,
        " ".repeat(control::MAX_REQUEST_BYTES + 1),
    ).as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 413 "));
    assert_eq!(
        control
            .call("DELETE", "/v1/leases/bad-id", true, "")
            .await
            .0,
        400
    );
    wait_for_slots(&leases, 0, 0).await;
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn dropping_http_create_connection_revokes_while_backend_is_creating() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let stream = control
        .send(
            "POST",
            "/v1/leases",
            &format!("Authorization: Bearer {TOKEN}\r\n"),
            &control_body().to_string(),
        )
        .await;
    backend.faults.create_started.notified().await;
    drop(stream);
    gate.add_permits(1);
    timeout(
        Duration::from_secs(1),
        backend.faults.remove_attempted.notified(),
    )
    .await
    .unwrap();
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    control.stop().await;
    leases.shutdown().await.unwrap();
}
