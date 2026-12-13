use super::*;
use patina_execution::launcher::{
    CreateSessionBoxLease, CreatedSessionBoxLease, SESSION_BOX_LEASES_PATH, SESSION_BOXES_PATH,
    SessionBoxKey,
};

async fn lease(
    control: &TestControl,
    mut request: CreateLease,
    key: &SessionBoxKey,
) -> (CreatedSessionBoxLease, Client) {
    request.heartbeat_ms = Some(10_000);
    let body = serde_json::to_string(&CreateSessionBoxLease {
        lease: request,
        session_box: key.clone(),
    })
    .unwrap();
    let (status, body) = control
        .call("POST", SESSION_BOX_LEASES_PATH, true, &body)
        .await;
    assert_eq!(status, 201, "{body}");
    let created: CreatedSessionBoxLease = serde_json::from_str(&body).unwrap();
    let (status, socket) = control
        .upgrade(created.lease.identity.lease_id, created.lease.attachment)
        .await;
    assert_eq!(status, 101);
    let client = Client::attach(
        socket,
        created.lease.identity,
        created.lease.execution_token.clone(),
        Instant::now() + Duration::from_secs(3),
        patina_execution::Limits::default(),
        1024,
    )
    .await
    .unwrap();
    (created, client)
}

fn key() -> SessionBoxKey {
    SessionBoxKey {
        session_id: Uuid::now_v7(),
        generation: Uuid::new_v4(),
        previous_policy: None,
    }
}

async fn stop(control: &TestControl, leases: &Leases, box_: &CreatedSessionBoxLease) {
    let id = box_.lease.identity.lease_id;
    if box_.session_box.restarted {
        let path = format!("{SESSION_BOX_LEASES_PATH}/{id}/reuse-workspace");
        assert_eq!(control.call("POST", &path, true, "").await.0, 204);
    } else {
        leases
            .import_workspace(id, b"committed archive")
            .await
            .unwrap();
    }
    assert_eq!(
        leases.export_workspace(id).await.unwrap(),
        b"committed archive"
    );
    assert_eq!(
        leases.export_workspace(id).await.unwrap(),
        b"committed archive"
    );
    let path = format!("{SESSION_BOX_LEASES_PATH}/{id}/retain");
    assert_eq!(control.call("POST", &path, true, "").await.0, 204);
}

#[tokio::test]
async fn session_box_restart_reuses_disk_with_fresh_runner_and_revoke_removes() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let request = request();
    let mut key = key();
    let (first, first_client) = lease(&control, request.clone(), &key).await;
    assert!(!first.session_box.restarted);
    stop(&control, &leases, &first).await;
    assert!(backend.is_stopped(&first.session_box.name).await.unwrap());
    drop(first_client);
    key.previous_policy = Some(first.session_box.policy_digest.clone());
    let (unrelated, _client) = lease(&control, super::request(), &key).await;
    assert!(!unrelated.session_box.restarted);
    assert_ne!(unrelated.session_box.name, first.session_box.name);
    leases
        .delete_lease(unrelated.lease.identity.lease_id)
        .await
        .unwrap();
    let (second, _client) = lease(&control, request, &key).await;
    assert!(second.session_box.restarted);
    assert_eq!(first.session_box.name, second.session_box.name);
    assert_ne!(
        first.lease.identity.lease_id,
        second.lease.identity.lease_id
    );
    assert_ne!(
        serde_json::to_value(first.lease.execution_token).unwrap(),
        serde_json::to_value(&second.lease.execution_token).unwrap()
    );
    stop(&control, &leases, &second).await;
    let (third, _client) = lease(
        &control,
        CreateLease {
            application_id: second.lease.identity.application_id,
            ..super::request()
        },
        &key,
    )
    .await;
    assert!(third.session_box.restarted);
    assert_eq!(
        control
            .call(
                "DELETE",
                &format!("{LEASES_PATH}/{}", third.lease.identity.lease_id),
                true,
                ""
            )
            .await
            .0,
        204
    );
    assert!(backend.list().await.unwrap().is_empty());
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn session_box_policy_change_recreates_and_startup_keeps_only_stopped_session_boxes() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let request = request();
    let mut key = key();
    let (first, _client) = lease(&control, request.clone(), &key).await;
    stop(&control, &leases, &first).await;
    control.stop().await;
    leases.shutdown().await.unwrap();
    let prefix = deployment().box_prefix();
    backend.seed(format!("{prefix}{}", Uuid::now_v7())).await;
    backend
        .seed(self::key().name(&prefix, request.application_id))
        .await;
    let leases = start(Arc::clone(&backend), limits()).await;
    assert_eq!(
        backend.list().await.unwrap(),
        std::slice::from_ref(&first.session_box.name)
    );
    let control = TestControl::start(Arc::clone(&leases)).await;
    key.previous_policy = Some(first.session_box.policy_digest.clone());
    let (second, _client) = lease(
        &control,
        CreateLease {
            memory_mib: 1536,
            ..request
        },
        &key,
    )
    .await;
    assert!(!second.session_box.restarted);
    assert_ne!(
        second.session_box.policy_digest,
        first.session_box.policy_digest
    );
    assert_eq!(backend.faults.cold_creates.lock().await.len(), 2);
    assert!(backend.faults.restarts.lock().await.is_empty());
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn session_box_cap_evicts_oldest_and_control_only_evicts_idle_owned_boxes() {
    let backend = Arc::new(FakeBackend::default());
    let directory = TestDirectory::new();
    let usage = directory.0.join("usage");
    let host =
        || Leases::start_with_usage(backend.clone(), deployment(), limits(), Some(usage.clone()));
    let leases = host().await.unwrap();
    let control = TestControl::start(Arc::clone(&leases)).await;
    let request = request();
    let (first, _first_client) = lease(&control, request.clone(), &key()).await;
    stop(&control, &leases, &first).await;
    let (second, _second_client) = lease(&control, request.clone(), &key()).await;
    stop(&control, &leases, &second).await;
    let (oldest, newest) = if first.session_box.name > second.session_box.name {
        (&first, &second)
    } else {
        (&second, &first)
    };
    for (box_, seconds) in [(oldest, 1), (newest, 2)] {
        std::fs::File::open(usage.join(&box_.session_box.name))
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_modified(std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)),
            )
            .unwrap();
    }
    control.stop().await;
    leases.shutdown().await.unwrap();
    let leases = host().await.unwrap();
    let control = TestControl::start(Arc::clone(&leases)).await;
    let (third, _third_client) = lease(&control, request, &key()).await;
    assert!(
        !backend
            .list()
            .await
            .unwrap()
            .contains(&oldest.session_box.name)
    );
    let path =
        |box_: &CreatedSessionBoxLease| format!("{SESSION_BOXES_PATH}/{}", box_.session_box.name);
    assert_eq!(control.call("DELETE", &path(&third), true, "").await.0, 409);
    assert_eq!(
        control.call("DELETE", &path(newest), false, "").await.0,
        401
    );
    assert_eq!(control.call("DELETE", &path(newest), true, "").await.0, 204);
    assert_eq!(control.call("DELETE", &path(newest), true, "").await.0, 204);
    assert_eq!(backend.list().await.unwrap(), [third.session_box.name]);
    control.stop().await;
    leases.shutdown().await.unwrap();
}
