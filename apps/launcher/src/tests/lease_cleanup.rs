use super::*;

#[tokio::test(start_paused = true)]
async fn expiry_during_create_notifies_worker_and_waits_to_remove() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases
        .create(
            CreateLease {
                lifetime_ms: 200,
                ..request()
            },
            Instant::now(),
        )
        .await
        .unwrap();
    backend.faults.create_started.notified().await;
    advance(Duration::from_millis(200)).await;
    assert!(matches!(pending.ready().await, Err(CreateError::Revoked)));
    assert!(backend.faults.remove_calls.lock().await.is_empty());
    wait_for_slots(&leases, 1, 0).await;
    gate.add_permits(1);
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn delete_revokes_in_flight_create_before_serialized_removal() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases.create(request(), Instant::now()).await.unwrap();
    backend.faults.create_started.notified().await;
    let id = pending.id();
    leases.delete_lease(id).await.unwrap();
    leases.delete_lease(id).await.unwrap();
    assert!(matches!(pending.ready().await, Err(CreateError::Revoked)));
    assert!(backend.faults.remove_calls.lock().await.is_empty());
    wait_for_slots(&leases, 1, 0).await;
    gate.add_permits(1);
    wait_for_slots(&leases, 0, 0).await;
    assert_eq!(*backend.faults.remove_calls.lock().await, [name(id)]);
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn ambiguous_removal_retains_capacity_until_retry_confirms_absence() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(
        Arc::clone(&backend),
        Limits {
            slots: 1,
            ..limits()
        },
    )
    .await;
    let created = create(&leases, request()).await;
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::TimedOutAfterRemoval);
    leases
        .delete_lease(created.identity.lease_id)
        .await
        .unwrap();
    wait_for_slots(&leases, 1, 1).await;
    assert!(backend.list().await.unwrap().is_empty());
    assert!(matches!(
        leases.create(request(), Instant::now()).await,
        Err(CreateError::Capacity)
    ));
    advance(
        RETRY_INTERVAL
            .checked_sub(Duration::from_millis(1))
            .unwrap(),
    )
    .await;
    assert_eq!(backend.faults.remove_calls.lock().await.len(), 1);
    advance(Duration::from_millis(1)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert_eq!(backend.faults.remove_calls.lock().await.len(), 2);
    create(&leases, request()).await;
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn failed_create_rolls_back_and_shutdown_retries_quarantine() {
    let backend = Arc::new(FakeBackend::with_faults(FakeFaults {
        fail_create: true,
        ..FakeFaults::default()
    }));
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::Failed);
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases.create(request(), Instant::now()).await.unwrap();
    assert!(matches!(pending.ready().await, Err(CreateError::Backend)));
    wait_for_slots(&leases, 1, 1).await;
    assert_eq!(backend.list().await.unwrap().len(), 1);
    leases.shutdown().await.unwrap();
    assert!(backend.list().await.unwrap().is_empty());
    assert!(matches!(
        leases.create(request(), Instant::now()).await,
        Err(CreateError::Unavailable)
    ));
}

#[tokio::test(start_paused = true)]
async fn shutdown_reports_unreconciled_box_and_restart_reaps_it() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let created = create(&leases, request()).await;
    backend
        .faults
        .removes
        .lock()
        .await
        .extend([RemoveFault::Failed, RemoveFault::Failed]);
    assert!(matches!(
        leases.shutdown().await,
        Err(ReconcileError::Shutdown)
    ));
    wait_for_slots(&leases, 1, 1).await;
    assert_eq!(
        backend.list().await.unwrap(),
        [name(created.identity.lease_id)]
    );
    let restarted = start(Arc::clone(&backend), limits()).await;
    assert!(backend.list().await.unwrap().is_empty());
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn backend_exit_revokes_and_removes_the_box() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let created = create(&leases, request()).await;
    backend.exit(&name(created.identity.lease_id)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_reaps_only_exact_owned_names_and_changes_incarnation() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let owned = name(Uuid::now_v7());
    let foreign = [
        format!("patina-another-{}", Uuid::now_v7()),
        format!("{owned}-copy"),
        name(Uuid::new_v4()),
        format!("{}{}", deployment().box_prefix(), Uuid::now_v7().simple()),
        owned.to_uppercase(),
    ];
    for value in foreign.iter().chain(std::iter::once(&owned)) {
        backend.seed(value.clone()).await;
    }
    leases.shutdown().await.unwrap();
    let restarted = start(Arc::clone(&backend), limits()).await;
    let names = backend.list().await.unwrap();
    assert_eq!(names.len(), foreign.len());
    assert!(foreign.iter().all(|name| names.contains(name)));
    assert_ne!(
        restarted.health().await.launcher_incarnation,
        leases.health().await.launcher_incarnation
    );
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_fails_closed_when_inventory_or_removal_is_ambiguous() {
    let backend = Arc::new(FakeBackend::with_faults(FakeFaults {
        fail_list: true.into(),
        ..FakeFaults::default()
    }));
    assert!(matches!(
        Leases::start(backend, deployment(), limits()).await,
        Err(ReconcileError::Inventory(_))
    ));

    let backend = Arc::new(FakeBackend::default());
    backend.seed(name(Uuid::now_v7())).await;
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::TimedOutAfterRemoval);
    assert!(matches!(
        Leases::start(
            Arc::clone(&backend) as Arc<dyn Backend>,
            deployment(),
            limits()
        )
        .await,
        Err(ReconcileError::Remove(_))
    ));
    assert!(backend.list().await.unwrap().is_empty());
}
