use bytes::Bytes;
use patina_contracts::v1::{FailureCode, SessionFilePath};
use patina_object_store::{ObjectStore, ObjectStoreError};
use patina_store::{
    box_capacity::Dispatch,
    execution::{ClaimedRun, RunFence, claim_with_ready_box},
    retention::delete_pending_session_batch,
    runs::{AcceptRunOutcome, request_run_cancel},
    session_files::{
        WorkspaceWrite, load_run_workspace, prepare_session_file_upload, prepare_workspace_upload,
        record_session_workspace, session_file_prefix,
    },
    sessions::{
        CreateSessionOutcome, RequestSessionDeletionOutcome, create_session,
        request_session_deletion,
    },
    test_support::dispatch_run,
};
use uuid::Uuid;

use super::{Fixture, LEASE, QUEUE, TestResult};
use crate::session_files::clean_prefixes;

#[derive(Default)]
pub(crate) struct RecordingStore {
    fail_prefix: Option<String>,
    deleted: std::sync::Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl ObjectStore for RecordingStore {
    async fn probe(&self) -> Result<(), ObjectStoreError> {
        Err(ObjectStoreError::Request)
    }

    async fn put(&self, _: &str, _: Bytes) -> Result<(), ObjectStoreError> {
        Err(ObjectStoreError::Request)
    }

    async fn get(&self, _: &str) -> Result<Option<Bytes>, ObjectStoreError> {
        Err(ObjectStoreError::Request)
    }

    async fn delete(&self, _: &str) -> Result<(), ObjectStoreError> {
        Err(ObjectStoreError::Request)
    }

    async fn delete_prefix(&self, prefix: &str) -> Result<(), ObjectStoreError> {
        if self.fail_prefix.as_deref() == Some(prefix) {
            return Err(ObjectStoreError::Request);
        }
        self.deleted.lock().unwrap().push(prefix.to_owned());
        Ok(())
    }
}

#[tokio::test]
async fn session_files_cleanup_recovers_late_put_after_retention_and_crash() -> TestResult {
    let f = Fixture::new(None).await?;
    let session = f.session().await?;
    let store = super::MemoryObjects::default();
    let app = Some(f.app);
    let upload = prepare_session_file_upload(
        &f.pool,
        f.scope(),
        session,
        "late".to_owned().try_into()?,
        1,
    )
    .await?
    .unwrap();
    assert_eq!(
        request_session_deletion(&f.pool, f.scope(), session).await?,
        RequestSessionDeletionOutcome::Accepted
    );
    clean_prefixes(&f.pool, app, &store, 10).await?;
    assert!(delete_pending_session_batch(&f.pool, app, 10, 10).await?);

    // PUT completes after retention. The uploader never records metadata or discards the key.
    let key = upload.object_key().to_owned();
    store.put(&key, Bytes::from_static(b"x")).await?;
    drop(upload);
    clean_prefixes(&f.pool, app, &store, 10).await?;
    assert!(store.get(&key).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn session_files_worker_retries_failed_prefix_before_deleting_rows() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let pool = &fixture.pool;
    let failed = fixture.session().await?;
    let next = fixture.session().await?;
    let live = fixture.session().await?;
    let file = SessionFilePath::try_from(String::from("example.txt"))?;
    for session in [failed, next, live] {
        prepare_session_file_upload(pool, fixture.scope(), session, file.clone(), 1)
            .await?
            .unwrap()
            .record([1; 32])
            .await?
            .unwrap();
    }
    for session in [failed, next] {
        assert_eq!(
            request_session_deletion(pool, fixture.scope(), session).await?,
            RequestSessionDeletionOutcome::Accepted
        );
    }
    let scoped = Some(fixture.app);
    assert!(!delete_pending_session_batch(pool, scoped, 10, 10).await?);
    let failed_prefix = session_file_prefix(fixture.app, failed);
    let next_prefix = session_file_prefix(fixture.app, next);
    let mut store = RecordingStore {
        fail_prefix: Some(failed_prefix.clone()),
        deleted: std::sync::Mutex::new(Vec::new()),
    };
    clean_prefixes(pool, scoped, &store, 10).await?;
    assert_eq!(
        store.deleted.get_mut().unwrap().as_slice(),
        std::slice::from_ref(&next_prefix)
    );
    while delete_pending_session_batch(pool, scoped, 10, 10).await? {}
    let file_sessions = || {
        sqlx::query_scalar::<_, uuid::Uuid>(
            "SELECT session_id FROM session_file WHERE application_id = $1 ORDER BY session_id",
        )
        .bind(fixture.app.0)
        .fetch_all(pool)
    };
    let mut expected = [failed.0, live.0];
    expected.sort_unstable();
    assert_eq!(file_sessions().await?, expected);

    store.fail_prefix = None;
    clean_prefixes(pool, scoped, &store, 10).await?;
    assert_eq!(
        *store.deleted.get_mut().unwrap(),
        [next_prefix, failed_prefix]
    );
    while delete_pending_session_batch(pool, scoped, 10, 10).await? {}
    assert_eq!(file_sessions().await?, [live.0]);
    Ok(())
}

async fn claim_workspace(fixture: &Fixture, path: SessionFilePath) -> TestResult<ClaimedRun> {
    claim_workspace_with_tools(fixture, path, patina_store::runs::RequestedTools::default()).await
}
async fn claim_task_workspace(fixture: &Fixture) -> TestResult<(ClaimedRun, Uuid)> {
    use patina_contracts::v1::{McpAuthMode, McpServerSelection, McpToolSelection};
    let server=sqlx::query_scalar("INSERT INTO mcp_server(application_id,name,url,auth_modes) VALUES($1,'docs','https://mcp.example/mcp',ARRAY['none']) RETURNING id").bind(fixture.app.0).fetch_one(&fixture.pool).await?;
    let selection = [McpServerSelection {
        server_id: server,
        auth_mode: McpAuthMode::None,
        bearer: None,
        connection_id: None,
        tools: McpToolSelection::All,
        resources: Vec::new(),
        prompt: None,
    }];
    let tools = patina_store::runs::RequestedTools {
        mcp_servers: &selection,
        ..Default::default()
    };
    Ok((
        claim_workspace_with_tools(
            fixture,
            SessionFilePath::try_from("a.bin".to_owned())?,
            tools,
        )
        .await?,
        server,
    ))
}
async fn claim_workspace_with_tools(
    fixture: &Fixture,
    path: SessionFilePath,
    tools: patina_store::runs::RequestedTools<'_>,
) -> TestResult<ClaimedRun> {
    let pool = &fixture.pool;
    sqlx::query(
        "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter,
             capabilities, settings, credential_ref, deadline_ms, max_output_tokens)
         VALUES ($1, 2, 'agent', 'patina', '{}',
                 '{\"model\":\"scripted\",\"sandboxMode\":\"always\"}', $2, 60000, 128)",
    )
    .bind(&fixture.profile.0)
    .bind(format!("apikey:{}", fixture.profile.0))
    .execute(pool)
    .await?;
    let CreateSessionOutcome::Created(session) =
        create_session(pool, fixture.scope(), &fixture.profile, 2, None).await?
    else {
        return Err("box profile session was not created".into());
    };
    let session = session.id;
    prepare_session_file_upload(pool, fixture.scope(), session, path, 1)
        .await?
        .unwrap()
        .record([1; 32])
        .await?
        .unwrap();
    let AcceptRunOutcome::Accepted(accepted) = fixture
        .submit_with_tools(
            session,
            60_000,
            "run",
            "current input",
            patina_store::runs::RunOptions::default(),
            tools,
        )
        .await?
    else {
        return Err("box run was not accepted".into());
    };
    let worker = fixture.registration(true).await?;
    let Dispatch::PrepareBox(candidate) = dispatch_run(
        pool,
        &worker,
        Some(fixture.app),
        LEASE,
        QUEUE,
        Some(patina_store::box_capacity::BoxHosting {
            max_lifetime_ms: 60_000,
            named_network: false,
        }),
    )
    .await?
    else {
        return Err("box run was not selected".into());
    };
    // These store tests do several remote transactions without a worker heartbeat.
    let claimed = claim_with_ready_box(pool, &worker, Some(fixture.app), 30_000, QUEUE, candidate)
        .await?
        .ok_or("box run was not claimed")?;
    let fence = claimed.fence;
    assert_eq!(fence.run_id, accepted.run.id);
    Ok(claimed)
}

#[tokio::test]
async fn workspace_quota_uses_sizes_after_shrinks_and_drops_growth_in_path_order() -> TestResult {
    const MIB: usize = 1024 * 1024;
    let fixture = Fixture::new(None).await?;
    let claim = claim_workspace(&fixture, SessionFilePath::try_from("a.bin".to_owned())?).await?;
    let run = claim.fence;
    let session = claim.session_id;
    let write = |path: &str, mib: usize| -> TestResult<WorkspaceWrite> {
        Ok(WorkspaceWrite {
            path: path.to_owned().try_into()?,
            object_id: Uuid::now_v7(),
            size: mib * MIB,
            sha256: [1; 32],
        })
    };
    let baseline = vec![write("a.bin", 8)?, write("b.bin", 8)?, write("z.bin", 16)?];
    let save_with = async |writes: Vec<WorkspaceWrite>, too_large| {
        let ids: Vec<_> = writes.iter().map(|w| w.object_id).collect();
        assert!(prepare_workspace_upload(&fixture.pool, run, session, &ids).await?);
        record_session_workspace(&fixture.pool, run, session, writes, &[], too_large, || {
            false
        })
        .await
    };
    let save = |writes| save_with(writes, vec![]);
    assert_eq!(
        save(baseline)
            .await?
            .ok_or("baseline not committed")?
            .stored,
        3
    );
    let changed = save(vec![write("a.bin", 16)?, write("z.bin", 8)?])
        .await?
        .ok_or("change set not committed")?;
    assert_eq!((changed.stored, changed.dropped.len()), (2, 0));
    let files = |snapshot: patina_store::session_files::WorkspaceSnapshot| {
        snapshot
            .files
            .into_iter()
            .map(|f| (f.path, f.size / (1024 * 1024)))
            .collect::<Vec<_>>()
    };
    let load = || load_run_workspace(&fixture.pool, run);
    assert_eq!(
        files(load().await?.ok_or("workspace missing")?),
        [
            ("a.bin".into(), 16),
            ("b.bin".into(), 8),
            ("z.bin".into(), 8)
        ]
    );

    let over = save_with(
        vec![write("d.bin", 8)?, write("z.bin", 0)?, write("c.bin", 8)?],
        vec!["big.bin".to_owned().try_into()?],
    )
    .await?
    .ok_or("over-limit change set not committed")?;
    assert_eq!(over.stored, 2);
    let report = patina_store::admin::runs::find_run_detail(&fixture.pool, run.run_id)
        .await?
        .and_then(|detail| detail.workspace_drops)
        .ok_or("missing workspace drop report")?;
    assert_eq!(
        serde_json::to_value(report.0)?,
        serde_json::json!({"files": [
            {"path": "big.bin", "reason": "file_too_large"},
            {"path": "d.bin", "reason": "session_full"},
        ], "omitted": 0})
    );
    let raw = fixture.events(run.run_id).await?;
    assert!(raw.iter().all(|(_, kind, _)| kind != "files.dropped"));
    let (seq, kind, payload) = raw
        .into_iter()
        .find(|(_, _, payload)| payload.get("workspaceDrops").is_some())
        .ok_or("missing operator event metadata")?;
    let event = patina_contracts::v1::RunEvent::from_payload(
        run.run_id,
        seq,
        "2026-12-11T00:00:00Z".into(),
        &kind,
        payload,
    )?;
    assert!(serde_json::to_value(event)?.get("workspaceDrops").is_none());
    let public =
        patina_store::events::list_run_events(&fixture.pool, fixture.app, run.run_id, 0, 100)
            .await?;
    assert!(
        public
            .iter()
            .all(|event| event.payload.get("workspaceDrops").is_none())
    );
    assert_eq!(
        files(load().await?.ok_or("workspace missing")?),
        [
            ("a.bin".into(), 16),
            ("b.bin".into(), 8),
            ("c.bin".into(), 8),
            ("z.bin".into(), 0)
        ]
    );
    Ok(())
}

#[tokio::test]
async fn workspace_import_restores_legacy_skills_and_skips_gateway_results() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let claim =
        claim_workspace(&fixture, SessionFilePath::try_from("keep.txt".to_owned())?).await?;
    for path in ["@results/input.json", "@skills/legacy.txt"] {
        sqlx::query(
            "INSERT INTO session_file (application_id, session_id, path, object_key, size, sha256, origin)
             VALUES ($1, $2, $3, $4, 0, $5, 'application')",
        )
        .bind(fixture.app.0).bind(claim.session_id.0).bind(path)
        .bind(format!("{}{}", session_file_prefix(fixture.app, claim.session_id), Uuid::now_v7()))
        .bind([0u8; 32].as_slice()).execute(&fixture.pool).await?;
    }
    let snapshot = load_run_workspace(&fixture.pool, claim.fence)
        .await?
        .ok_or("workspace missing")?;
    let mut paths: Vec<_> = snapshot
        .files
        .iter()
        .map(|file| file.path.as_str())
        .collect();
    paths.sort_unstable();
    assert_eq!(paths, ["@skills/legacy.txt", "keep.txt"]);
    Ok(())
}

#[tokio::test]
async fn workspace_recording_checks_stop_cancel_and_fence_before_publishing() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let pool = &fixture.pool;
    let path = SessionFilePath::try_from("gone".to_owned())?;
    let claimed = claim_workspace(&fixture, path.clone()).await?;
    let fence = claimed.fence;
    let session = claimed.session_id;
    let id = Uuid::now_v7();
    assert!(prepare_workspace_upload(pool, fence, session, &[id]).await?);
    let change = || WorkspaceWrite {
        path: SessionFilePath::try_from("new".to_owned()).unwrap(),
        object_id: id,
        size: 3,
        sha256: [2; 32],
    };
    let stale = RunFence {
        fence: fence.fence + 1,
        ..fence
    };
    for (identity, stopping) in [(stale, false), (fence, true)] {
        assert!(
            record_session_workspace(
                pool,
                identity,
                session,
                vec![change()],
                std::slice::from_ref(&path),
                vec![],
                || stopping
            )
            .await?
            .is_none()
        );
    }
    let checks = std::sync::atomic::AtomicUsize::new(0);
    assert!(
        record_session_workspace(
            pool,
            fence,
            session,
            vec![change()],
            std::slice::from_ref(&path),
            vec![],
            || { checks.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 2 }
        )
        .await?
        .is_none()
    );
    assert_eq!(
        load_run_workspace(pool, fence).await?.unwrap().files[0].path,
        "gone"
    );
    let saved = record_session_workspace(
        pool,
        fence,
        session,
        vec![change()],
        &[path],
        vec![],
        || false,
    )
    .await?
    .ok_or("workspace was not committed")?;
    assert_eq!(
        (saved.stored, saved.removed, saved.dropped.len()),
        (1, 1, 0)
    );
    assert_eq!(
        load_run_workspace(pool, fence).await?.unwrap().files[0].path,
        "new"
    );
    request_run_cancel(pool, fixture.scope(), fence.run_id).await?;
    assert!(
        record_session_workspace(pool, fence, session, vec![change()], &[], vec![], || false)
            .await?
            .is_none()
    );
    let files: Vec<String> = sqlx::query_scalar(
        "SELECT path FROM session_file WHERE application_id = $1 AND session_id = $2 ORDER BY path",
    )
    .bind(fixture.app.0)
    .bind(session.0)
    .fetch_all(pool)
    .await?;
    assert_eq!(files, ["new"]);
    Ok(())
}

#[tokio::test]
async fn a_boxed_run_parks_only_after_its_workspace_is_saved_and_resumes_in_a_new_box() -> TestResult
{
    use crate::run_error::{PendingPark, RunError};
    use patina_store::mcp_tasks::{Poll, Recorded, claim_due, record_poll};

    let fixture = Fixture::new(None).await?;
    let (claim, server) = claim_task_workspace(&fixture).await?;
    let worker = fixture.worker();
    let park = || Err(RunError::Park(Box::new(PendingPark::fixture(server))));
    assert!(matches!(
        worker.settle_park(claim.fence, park(), false, None).await,
        Err(RunError::Failed(_))
    ));
    assert_eq!(
        fixture.snapshot(claim.fence.run_id).await?.status,
        "running"
    );
    assert!(matches!(
        worker.settle_park(claim.fence, park(), true, None).await,
        Err(RunError::Parked)
    ));
    let status: String =
        sqlx::query_scalar("SELECT status::text FROM run WHERE application_id = $1 AND id = $2")
            .bind(fixture.app.0)
            .bind(claim.fence.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(status, "waiting_mcp_task");

    let claims = claim_due(
        &fixture.pool,
        Some(fixture.app),
        "supervisor",
        8,
        std::time::Duration::from_secs(30),
    )
    .await?;
    assert_eq!(
        record_poll(
            &fixture.pool,
            &claims[0],
            "supervisor",
            Poll::Ready { outcome: "{}" }
        )
        .await?,
        Recorded::Recorded
    );
    let worker = fixture.registration(true).await?;
    let Dispatch::PrepareBox(candidate) = dispatch_run(
        &fixture.pool,
        &worker,
        Some(fixture.app),
        LEASE,
        QUEUE,
        Some(patina_store::box_capacity::BoxHosting {
            max_lifetime_ms: 60_000,
            named_network: false,
        }),
    )
    .await?
    else {
        return Err("the resumed run should ask for a new box".into());
    };
    let resumed = claim_with_ready_box(
        &fixture.pool,
        &worker,
        Some(fixture.app),
        LEASE,
        QUEUE,
        candidate,
    )
    .await?
    .ok_or("the resumed run should be claimed with its new box")?;
    assert!(resumed.resumed);
    assert!(resumed.fence.fence > claim.fence.fence);
    Ok(())
}

#[tokio::test]
async fn a_boxed_run_without_a_saved_workspace_does_not_park() -> TestResult {
    use crate::run_error::{PendingPark, RunError};

    let fixture = Fixture::new(None).await?;
    let (claim, server) = claim_task_workspace(&fixture).await?;
    let worker = fixture.worker();
    let pending = Err(RunError::Park(Box::new(PendingPark::fixture(server))));
    let result = worker.settle_park(claim.fence, pending, false, None).await;
    assert!(
        matches!(
            &result,
            Err(RunError::Failed(failure)) if matches!(failure.code, FailureCode::UnsupportedCapability)
        ),
        "a worker without object storage cannot keep the workspace of a parked run"
    );
    assert_eq!(
        fixture.snapshot(claim.fence.run_id).await?.status,
        "running"
    );
    Ok(())
}

#[tokio::test]
async fn a_deadline_reached_before_parking_fails_the_run_with_deadline_exceeded() -> TestResult {
    use crate::run_error::{PendingPark, RunError};

    let fixture = Fixture::new(None).await?;
    let (claim, server) = super::external_mcp::enqueue_with_server(&fixture).await?;
    let run = claim.fence.run_id;
    sqlx::query(
        "UPDATE run SET execution_deadline_at = clock_timestamp()
         WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    let worker = fixture.worker();
    worker
        .supervise(
            &claim,
            &tokio_util::sync::CancellationToken::new(),
            |_| async { Err(RunError::Park(Box::new(PendingPark::fixture(server)))) },
        )
        .await;
    let snapshot = fixture.snapshot(run).await?;
    assert_eq!(snapshot.status, "failed");
    assert_eq!(snapshot.failure_code.as_deref(), Some("deadline_exceeded"));
    Ok(())
}
