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
    stall_read: AtomicBool,
    stall_write: AtomicBool,
    started: tokio::sync::Notify,
    resume: tokio::sync::Notify,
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
        if self.stall_write.load(Ordering::Relaxed) {
            self.started.notify_one();
            self.resume.notified().await;
        }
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
        if self.stall_read.load(Ordering::Relaxed) {
            self.started.notify_one();
            self.resume.notified().await;
        }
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
    let submitted = fixture
        .submit(session, "files-busy", "", prompt("keep running"))
        .await?;
    assert_eq!(submitted.status, StatusCode::ACCEPTED);
    let busy = upload(&fixture, &url, bytes).await?;
    assert_code(&busy, StatusCode::CONFLICT, "session_busy");
    assert_eq!(busy.id("runId"), submitted.id("runId"));
    let busy = call(&fixture.router, fixture.request("DELETE", &url), None).await?;
    assert_code(&busy, StatusCode::CONFLICT, "session_busy");
    assert_eq!(busy.id("runId"), submitted.id("runId"));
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
    {
        let created = fixture.new_session().await?;
        let session = Uuid::parse_str(created.id("id"))?;
        query("UPDATE session SET workflow_id = $3 WHERE application_id = $1 AND id = $2")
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
            "A workflow session keeps no files.",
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

#[tokio::test]
async fn team_files_are_actor_scoped_versioned_and_revocable_by_source() -> TestResult {
    let (f, _, base, source) = shared_report().await?;
    let session = source.as_str();
    let files = format!("/v1/sessions/{session}/files");
    let put = format!("{files}?path=report");
    let post = || f.request("POST", &format!("{base}/shares"));
    let share = || {
        call(
            &f.router,
            post(),
            Some(json!({"sessionId":session,"path":"report"})),
        )
    };
    let first = share().await?;
    let old = format!("{base}/files/{}", first.json.as_str().unwrap());
    let open = |path: &str| {
        f.router
            .clone()
            .oneshot(f.request("GET", path).body(Body::empty()).unwrap())
    };
    let bytes = to_bytes(open(&old).await?.into_body(), 64).await?;
    assert_eq!(&bytes[..], b"first");
    assert_eq!(
        upload(&f, &put, Bytes::from_static(b"replacement"))
            .await?
            .status,
        StatusCode::OK
    );
    assert_eq!(open(&old).await?.status(), StatusCode::NOT_FOUND);
    let current = format!("{base}/files/{}", share().await?.json.as_str().unwrap());
    let note = call(
        &f.router,
        post(),
        Some(json!({"sessionId":session,"finding":"price"})),
    )
    .await?;
    assert_eq!(note.status, StatusCode::OK);
    let view = call(&f.router, f.request("GET", &base), None).await?;
    assert_eq!(view.json["shares"].as_array().unwrap().len(), 2);
    let run = f
        .submit(
            session,
            "turn",
            "",
            json!({"input":{"kind":"text","text":"start"}}),
        )
        .await?;
    let run_path = format!("/v1/runs/{}", run.id("runId"));
    assert_team_hidden(&f, &base, &current, &files, &run_path, session).await?;
    let response = f
        .router
        .clone()
        .oneshot(
            f.request("DELETE", &format!("{base}/members/{session}"))
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    for path in [current, format!("{files}/content?path=report")] {
        assert_eq!(open(&path).await?.status(), StatusCode::NOT_FOUND);
    }
    let view = call(&f.router, f.request("GET", &base), None).await?;
    assert_eq!(view.json["shares"], json!([]));
    assert_eq!(view.json["members"][1]["revoked"], true);
    assert_eq!(
        f.submit(
            session,
            "new",
            "",
            json!({"input":{"kind":"text","text":"again"}})
        )
        .await?
        .status,
        StatusCode::NOT_FOUND
    );
    Ok(())
}

async fn assert_team_hidden(
    f: &Fixture,
    base: &str,
    current: &str,
    files: &str,
    run_path: &str,
    session: &str,
) -> TestResult {
    let other = Fixture::new().await?;
    for (key, actor) in [(&f.key, "other"), (&other.key, ACTOR)] {
        let scoped = |method: &str, path: &str| {
            Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", format!("Bearer {key}"))
                .header("patina-tenant", TENANT)
                .header("patina-actor", actor)
        };
        for (path, body) in [
            (
                format!("/v1/sessions/{session}/runs"),
                json!({"input":{"kind":"text","text":"recall history"}}),
            ),
            (
                format!("{base}/shares"),
                json!({"sessionId":session,"finding":"hidden"}),
            ),
        ] {
            assert_code(
                &call(
                    &f.router,
                    scoped("POST", &path).header("idempotency-key", "hidden"),
                    Some(body),
                )
                .await?,
                StatusCode::NOT_FOUND,
                "not_found",
            );
        }
        for path in [base, current, files, run_path] {
            assert_code(
                &call(&f.router, scoped("GET", path), None).await?,
                StatusCode::NOT_FOUND,
                "not_found",
            );
        }
        assert_code(
            &call(
                &f.router,
                scoped("POST", &format!("{run_path}/messages")).header("idempotency-key", "hidden"),
                Some(json!({"text":"hidden"})),
            )
            .await?,
            StatusCode::NOT_FOUND,
            "not_found",
        );
        assert_code(
            &call(
                &f.router,
                scoped("DELETE", &format!("{base}/members/{session}")),
                None,
            )
            .await?,
            StatusCode::NOT_FOUND,
            "not_found",
        );
    }
    Ok(())
}

async fn shared_report() -> TestResult<(Fixture, Arc<MemoryObjects>, String, String)> {
    let mut f = Fixture::new().await?;
    let objects = install(&mut f);
    let agent = |name: &str| json!({"name":name,"agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}},"send":true,"wake":false,"assign":name=="lead"});
    let team = call(
        &f.router,
        f.request("POST", "/v1/teams"),
        Some(json!({
            "members":[agent("lead"),agent("reader")],
            "limits":{"maxMessages":4,"maxParallel":2,"maxTasks":3,"maxTurns":8,"durationMs":10000}
        })),
    )
    .await?;
    assert_eq!(team.status, StatusCode::OK, "{}", team.json);
    let base = format!("/v1/teams/{}", team.id("id"));
    let session = team.json["members"][1]["sessionId"]
        .as_str()
        .ok_or("missing session")?;
    let files = format!("/v1/sessions/{session}/files");
    let put = format!("{files}?path=report");
    assert_eq!(
        upload(&f, &put, Bytes::from_static(b"first")).await?.status,
        StatusCode::OK
    );

    Ok((f, objects, base, session.to_owned()))
}

#[tokio::test]
async fn team_stalled_download_allows_revoke_and_unrelated_admission() -> TestResult {
    stalled_file("team").await
}

#[tokio::test]
async fn direct_stalled_download_allows_revoke_and_unrelated_admission() -> TestResult {
    stalled_file("GET").await
}

#[tokio::test]
async fn direct_stalled_upload_allows_revoke_and_unrelated_admission() -> TestResult {
    stalled_file("PUT").await
}

async fn stalled_file(operation: &str) -> TestResult {
    let (f, objects, base, session) = shared_report().await?;
    let unrelated = f.new_session().await?;
    let request = if operation == "PUT" {
        objects.stall_write.store(true, Ordering::Relaxed);
        f.request("PUT", &format!("/v1/sessions/{session}/files?path=report"))
            .header("content-type", "application/octet-stream")
            .body(Body::from("second"))?
    } else {
        let path = if operation == "team" {
            let shared = call(
                &f.router,
                f.request("POST", &format!("{base}/shares")),
                Some(json!({"sessionId":session,"path":"report"})),
            )
            .await?;
            format!("{base}/files/{}", shared.json.as_str().ok_or("share")?)
        } else {
            format!("/v1/sessions/{session}/files/content?path=report")
        };
        objects.stall_read.store(true, Ordering::Relaxed);
        f.request("GET", &path).body(Body::empty())?
    };
    let download = f.router.clone().oneshot(request);
    let competing = async {
        tokio::time::timeout(Duration::from_secs(3), objects.started.notified()).await?;
        let revoke = f.router.clone().oneshot(
            f.request("DELETE", &format!("{base}/members/{session}"))
                .body(Body::empty())?,
        );
        let admit = f.submit(
            unrelated.id("id"),
            "unrelated",
            "",
            json!({"input":{"kind":"text","text":"start"}}),
        );
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(biased;revoke,admit)
        })
        .await;
        objects.resume.notify_one();
        let (revoked, accepted) = result?;
        assert_eq!(revoked?.status(), StatusCode::NO_CONTENT);
        assert!(accepted?.status.is_success());
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (response, progress) = tokio::join!(download, competing);
    progress?;
    assert_eq!(response?.status(), StatusCode::NOT_FOUND);
    assert_eq!(objects.objects.lock().map_err(|_| "object lock")?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn session_files_reject_stale_download_and_late_replacement() -> TestResult {
    let mut f = Fixture::new().await?;
    let objects = install(&mut f);
    let session = f.new_session().await?;
    let base = format!("/v1/sessions/{}/files", session.id("id"));
    let path = format!("{base}?path=report");
    let read = format!("{base}/content?path=report");
    assert_eq!(
        upload(&f, &path, Bytes::from_static(b"first"))
            .await?
            .status,
        StatusCode::OK
    );
    objects.stall_read.store(true, Ordering::Relaxed);
    let download = f
        .router
        .clone()
        .oneshot(f.request("GET", &read).body(Body::empty())?);
    let replace = async {
        objects.started.notified().await;
        let result = upload(&f, &path, Bytes::from_static(b"second")).await;
        objects.resume.notify_one();
        result
    };
    let (stale, current) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(download, replace)
    })
    .await?;
    assert_eq!(current?.status, StatusCode::OK);
    assert_eq!(stale?.status(), StatusCode::NOT_FOUND);

    for recreate in [false, true] {
        objects.stall_write.store(true, Ordering::Relaxed);
        let put = upload(&f, &path, Bytes::from_static(b"late"));
        let delete = async {
            objects.started.notified().await;
            objects.stall_write.store(false, Ordering::Relaxed);
            if recreate {
                let created = upload(&f, &path, Bytes::from_static(b"temporary")).await?;
                assert_eq!(created.status, StatusCode::OK);
            }
            let result = call(&f.router, f.request("DELETE", &path), None).await;
            objects.resume.notify_one();
            result
        };
        let (late, removed) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(put, delete) })
                .await?;
        assert_eq!(removed?.status, StatusCode::NO_CONTENT);
        assert_code(&late?, StatusCode::CONFLICT, "conflict");
        assert_eq!(
            call(&f.router, f.request("GET", &read), None).await?.status,
            StatusCode::NOT_FOUND
        );
        assert!(
            objects
                .objects
                .lock()
                .map_err(|_| "object lock")?
                .is_empty()
        );
    }
    Ok(())
}

#[tokio::test]
async fn older_team_findings_remain_readable_until_revocation() -> TestResult {
    let (f, _, base, session) = shared_report().await?;
    let mut ids = Vec::new();
    for i in 0..65 {
        let note = call(
            &f.router,
            f.request("POST", &format!("{base}/shares")),
            Some(json!({"sessionId":session,"finding":format!("{}-{i}","x".repeat(128))})),
        )
        .await?;
        ids.push(note.json.as_str().ok_or("share")?.to_owned());
    }
    let snapshot = call(&f.router, f.request("GET", &base), None).await?;
    let recent = snapshot.json["shares"].as_array().unwrap();
    assert_eq!(recent.len(), 64);
    let lead = snapshot.json["members"][0]["sessionId"]
        .as_str()
        .ok_or("lead")?;
    let start = f.submit(lead, "read", "", prompt("read")).await?;
    assert_eq!(start.status, StatusCode::ACCEPTED, "{}", start.json);
    let run = super::accounting::claim(&f).await?;
    let mut list = json!({"action":"list"});
    let mut page = Value::Null;
    for _ in 0..17 {
        let patina_store::teams::Reply::Data(data) =
            patina_store::teams::command(&f.pool, run.fence, "list", &list).await?
        else {
            return Err("expected a preview page".into());
        };
        page = data;
        let Some(next) = page.get("nextPage") else {
            break;
        };
        list["page"] = next.clone();
    }
    assert!(page.get("nextPage").is_none());
    let oldest = &page["shares"][0];
    assert_eq!(oldest["finding"], "x".repeat(128));
    let id = oldest["id"].as_str().ok_or("old finding")?;
    assert!(!recent.iter().any(|s| s["id"] == id));
    let i = ids
        .iter()
        .position(|share| share == id)
        .ok_or("unknown share")?;
    let path = format!("{base}/shares/{id}");
    let read = || call(&f.router, f.request("GET", &path), None);
    let note = read().await?;
    assert_eq!(note.status, StatusCode::OK);
    assert_eq!(note.json["finding"], format!("{}-{i}", "x".repeat(128)));
    let other = Fixture::new().await?;
    assert_eq!(
        call(&other.router, other.request("GET", &path), None)
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &f.router,
            f.request("DELETE", &format!("{base}/members/{session}")),
            None
        )
        .await?
        .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(read().await?.status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn contract_errors_for_team_share_size_and_storage() -> TestResult {
    let (f, _, base, session) = shared_report().await?;
    let publish = |share| {
        call(
            &f.router,
            f.request("POST", &format!("{base}/shares")),
            Some(share),
        )
    };
    let share = publish(json!({"sessionId":session,"path":"report"})).await?;
    let file = format!("{base}/files/{}", share.json.as_str().ok_or("file")?);
    let absent = call(&router(f.pool.clone()), f.request("GET", &file), None).await?;
    assert_code(
        &absent,
        StatusCode::UNPROCESSABLE_ENTITY,
        "unsupported_capability",
    );
    let large = publish(json!({"sessionId":session,"finding":"x".repeat(1024*1024)})).await?;
    assert_code(&large, StatusCode::PAYLOAD_TOO_LARGE, "invalid_request");
    let doc: Value = serde_json::from_str(include_str!("../../../../openapi.json"))?;
    assert_error_schema(
        &doc["paths"]["/v1/teams/{id}/files/{share_id}"]["get"],
        absent.status,
    );
    assert_error_schema(&doc["paths"]["/v1/teams/{id}/shares"]["post"], large.status);
    Ok(())
}
