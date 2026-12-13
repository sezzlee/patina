use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use axum::body::Bytes;
use patina_api::router_with_object_store;
use patina_object_store::{ObjectStore, ObjectStoreError};

use super::*;

fn assert_code(reply: &Reply, status: StatusCode, code: &str) {
    assert_eq!(reply.status, status, "{}", reply.json);
    assert_eq!(reply.json["code"], code);
}

#[derive(Default)]
pub(super) struct MemoryObjects {
    objects: Mutex<BTreeMap<String, Bytes>>,
    fail_probe: AtomicBool,
    fail_after_put: AtomicBool,
}

#[async_trait]
impl ObjectStore for MemoryObjects {
    async fn probe(&self) -> Result<(), ObjectStoreError> {
        if self.fail_probe.load(Ordering::Relaxed) {
            Err(ObjectStoreError::Request)
        } else {
            Ok(())
        }
    }

    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
        self.objects
            .lock()
            .map_err(|_| ObjectStoreError::Request)?
            .insert(key.to_owned(), bytes);
        if self.fail_after_put.load(Ordering::Relaxed) {
            Err(ObjectStoreError::Request)
        } else {
            Ok(())
        }
    }

    async fn get(&self, key: &str) -> Result<Option<Bytes>, ObjectStoreError> {
        Ok(self
            .objects
            .lock()
            .map_err(|_| ObjectStoreError::Request)?
            .get(key)
            .cloned())
    }

    async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> {
        self.objects
            .lock()
            .map_err(|_| ObjectStoreError::Request)?
            .remove(key);
        Ok(())
    }

    async fn delete_prefix(&self, prefix: &str) -> Result<(), ObjectStoreError> {
        self.objects
            .lock()
            .map_err(|_| ObjectStoreError::Request)?
            .retain(|key, _| !key.starts_with(prefix));
        Ok(())
    }
}

fn install(fixture: &mut Fixture) -> Arc<MemoryObjects> {
    let objects = Arc::new(MemoryObjects::default());
    fixture.router = router_with_object_store(
        fixture.pool.clone(),
        Duration::from_millis(20),
        None,
        None,
        Some(objects.clone()),
    );
    objects
}

async fn upload(fixture: &Fixture, url: &str, bytes: Bytes) -> TestResult<Reply> {
    let response = fixture
        .router
        .clone()
        .oneshot(
            fixture
                .request("PUT", url)
                .header("content-type", "application/octet-stream")
                .body(Body::from(bytes))?,
        )
        .await?;
    let (parts, body) = response.into_parts();
    let body = to_bytes(body, 65_536).await?;
    Ok(Reply {
        status: parts.status,
        headers: parts.headers,
        json: serde_json::from_slice(&body)?,
    })
}

#[tokio::test]
async fn session_files_readiness_and_disabled_store() -> TestResult {
    let mut fixture = Fixture::new().await?;
    let created = fixture.new_session().await?;
    assert_eq!(created.status, StatusCode::CREATED);
    let session = created.id("id");
    let base = format!("/v1/sessions/{session}/files");
    let missing = call(&fixture.router, fixture.request("GET", &base), None).await?;
    missing.assert_error(
        StatusCode::UNPROCESSABLE_ENTITY,
        "unsupported_capability",
        "This instance keeps no session files.",
    );

    let objects = install(&mut fixture);
    let ready = Request::get("/health/ready");
    objects.fail_probe.store(true, Ordering::Relaxed);
    let unavailable = call(&fixture.router, ready, None).await?;
    unavailable.assert_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "The object store is not reachable.",
    );
    objects.fail_probe.store(false, Ordering::Relaxed);
    assert_eq!(
        call(&fixture.router, Request::get("/health/ready"), None)
            .await?
            .status,
        StatusCode::OK
    );
    Ok(())
}

#[tokio::test]
async fn session_files_reject_upload_to_reserved_roots() -> TestResult {
    let mut fixture = Fixture::new().await?;
    install(&mut fixture);
    let created = fixture.new_session().await?;
    let session = created.id("id");
    let base = format!("/v1/sessions/{session}/files");
    for root in ["results", "skills"] {
        let reserved = format!("{base}?path=%40{root}%2Finput.json");
        upload(&fixture, &reserved, Bytes::from_static(b"{}"))
            .await?
            .assert_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "The request is not valid: path.",
            );
    }
    assert_eq!(
        call(&fixture.router, fixture.request("GET", &base), None)
            .await?
            .json,
        json!({"files":[]})
    );
    Ok(())
}

#[tokio::test]
async fn session_files_list_download_and_delete_legacy_skills() -> TestResult {
    let mut fixture = Fixture::new().await?;
    install(&mut fixture);
    let created = fixture.new_session().await?;
    let session = created.id("id");
    let base = format!("/v1/sessions/{session}/files");
    let input = Bytes::from_static(b"legacy");
    let stored = upload(&fixture, &format!("{base}?path=legacy.txt"), input.clone()).await?;
    assert_eq!(stored.status, StatusCode::OK);
    query(
        "UPDATE session_file SET path = '@skills/legacy.txt'
         WHERE (application_id, session_id, path) = ($1, $2, 'legacy.txt')",
    )
    .bind(fixture.app)
    .bind(Uuid::parse_str(session)?)
    .execute(&fixture.pool)
    .await?;
    let path = "path=%40skills%2Flegacy.txt";
    let listed = call(&fixture.router, fixture.request("GET", &base), None).await?;
    assert_eq!(listed.json["files"][0]["path"], "@skills/legacy.txt");
    let download = fixture
        .router
        .clone()
        .oneshot(
            fixture
                .request("GET", &format!("{base}/content?{path}"))
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(download.status(), StatusCode::OK);
    assert_eq!(to_bytes(download.into_body(), input.len()).await?, input);
    let removed = call(
        &fixture.router,
        fixture.request("DELETE", &format!("{base}?{path}")),
        None,
    )
    .await?;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    Ok(())
}

#[tokio::test]
async fn session_files_wire_round_trip() -> TestResult {
    let mut fixture = Fixture::new().await?;
    install(&mut fixture);
    let created = fixture.new_session().await?;
    let session = created.id("id");
    let base = format!("/v1/sessions/{session}/files");
    let path = "notes%2Fhello%20world.txt";
    let url = format!("{base}?path={path}");
    let content = format!("{base}/content?path={path}");
    assert_eq!(
        call(&fixture.router, fixture.request("GET", &base), None)
            .await?
            .json,
        json!({ "files": [] })
    );
    let input = Bytes::from_static(b"hello");
    let uploaded = upload(&fixture, &url, input.clone()).await?;
    assert_eq!(uploaded.status, StatusCode::OK);
    let expected = json!({
        "path": "notes/hello world.txt",
        "size": 5,
        "sha256": "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
        "origin": "application",
        "runId": null,
        "updatedAt": wire_time(&uploaded.json, "updatedAt"),
    });
    assert_eq!(uploaded.json, expected);
    let listed = call(&fixture.router, fixture.request("GET", &base), None).await?;
    assert_eq!(listed.json, json!({ "files": [expected] }));
    let response = fixture
        .router
        .clone()
        .oneshot(fixture.request("GET", &content).body(Body::empty())?)
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "application/octet-stream"
    );
    assert_eq!(response.headers()["content-disposition"], "attachment");
    assert_eq!(response.headers()["x-content-type-options"], "nosniff");
    assert_eq!(response.headers()["content-length"], "5");
    assert_eq!(to_bytes(response.into_body(), 5).await?, input);

    let (other, key) = application(&fixture.pool).await?;
    assert_ne!(other, fixture.app);
    let denied = call(
        &fixture.router,
        Request::get(base.as_str())
            .header("authorization", format!("Bearer {key}"))
            .header("patina-tenant", TENANT)
            .header("patina-actor", ACTOR),
        None,
    )
    .await?;
    assert_code(&denied, StatusCode::NOT_FOUND, "not_found");
    let conflict = upload(&fixture, &format!("{base}?path=notes"), input.clone()).await?;
    assert_code(&conflict, StatusCode::CONFLICT, "conflict");
    let invalid = upload(
        &fixture,
        &format!("{base}?path=notes%2F..%2Fx"),
        input.clone(),
    )
    .await?;
    assert_code(&invalid, StatusCode::BAD_REQUEST, "invalid_request");
    let too_large = upload(&fixture, &url, Bytes::from(vec![0; 16 * 1024 * 1024 + 1])).await?;
    assert_code(&too_large, StatusCode::PAYLOAD_TOO_LARGE, "invalid_request");
    let removed = call(&fixture.router, fixture.request("DELETE", &url), None).await?;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    let gone = call(&fixture.router, fixture.request("GET", &content), None).await?;
    assert_code(&gone, StatusCode::NOT_FOUND, "not_found");
    Ok(())
}

#[tokio::test]
async fn session_files_failed_upload_keeps_current_object() -> TestResult {
    let mut fixture = Fixture::new().await?;
    let objects = install(&mut fixture);
    let created = fixture.new_session().await?;
    let session = created.id("id");
    let base = format!("/v1/sessions/{session}/files");
    let url = format!("{base}?path=example.txt");
    let original = upload(&fixture, &url, Bytes::from_static(b"original")).await?;
    assert_eq!(original.status, StatusCode::OK);
    let first_key = objects
        .objects
        .lock()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    objects.fail_after_put.store(true, Ordering::Relaxed);
    let failed = upload(&fixture, &url, Bytes::from_static(b"unconfirmed")).await?;
    assert_eq!(failed.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        call(&fixture.router, fixture.request("GET", &base), None)
            .await?
            .json,
        json!({ "files": [original.json] })
    );
    objects.fail_after_put.store(false, Ordering::Relaxed);
    assert_eq!(
        upload(&fixture, &url, Bytes::from_static(b"replacement"))
            .await?
            .status,
        StatusCode::OK
    );
    assert!(!objects.objects.lock().unwrap().contains_key(&first_key));
    assert_eq!(objects.objects.lock().unwrap().len(), 2);
    Ok(())
}

#[tokio::test]
async fn session_files_busy_blocks_mutations_only() -> TestResult {
    let mut fixture = Fixture::new().await?;
    let objects = install(&mut fixture);
    let created = fixture.new_session().await?;
    let session = created.id("id");
    let base = format!("/v1/sessions/{session}/files");
    let url = format!("{base}?path=example.txt");
    let bytes = Bytes::from_static(b"original");
    assert_eq!(
        upload(&fixture, &url, bytes.clone()).await?.status,
        StatusCode::OK
    );
    assert_eq!(
        fixture
            .submit(session, "files-busy", "", prompt("keep running"))
            .await?
            .status,
        StatusCode::ACCEPTED
    );
    let busy = upload(&fixture, &url, bytes).await?;
    assert_code(&busy, StatusCode::CONFLICT, "session_busy");
    let busy = call(&fixture.router, fixture.request("DELETE", &url), None).await?;
    assert_code(&busy, StatusCode::CONFLICT, "session_busy");
    assert_eq!(
        call(&fixture.router, fixture.request("GET", &base), None)
            .await?
            .status,
        StatusCode::OK
    );
    assert_eq!(objects.objects.lock().unwrap().len(), 1);
    Ok(())
}

#[tokio::test]
async fn session_files_reject_owned_sessions() -> TestResult {
    let mut fixture = Fixture::new().await?;
    let objects = install(&mut fixture);
    for owner in ["work_id", "workflow_id"] {
        let created = fixture.new_session().await?;
        let session = Uuid::parse_str(created.id("id"))?;
        let statement =
            format!("UPDATE session SET {owner} = $3 WHERE application_id = $1 AND id = $2");
        query(&statement)
            .bind(fixture.app)
            .bind(session)
            .bind(Uuid::now_v7())
            .execute(&fixture.pool)
            .await?;
        let base = format!("/v1/sessions/{session}/files");
        let reply = call(&fixture.router, fixture.request("GET", &base), None).await?;
        reply.assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_capability",
            "A session of a work or a workflow keeps no files.",
        );
        let url = format!("{base}?path=example.txt");
        let reply = upload(&fixture, &url, Bytes::from_static(b"denied")).await?;
        assert_code(
            &reply,
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_capability",
        );
    }
    assert!(objects.objects.lock().unwrap().is_empty());
    Ok(())
}
