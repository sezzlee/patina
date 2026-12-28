use super::*;

#[tokio::test]
async fn launcher_network_is_disabled_by_default() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    assert!(matches!(
        leases
            .create(
                CreateLease {
                    network_hosts: vec!["example.com".to_owned()],
                    ..request()
                },
                Instant::now(),
            )
            .await,
        Err(CreateError::Invalid)
    ));
    assert_eq!(leases.health().await.reserved_slots, 0);
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn creating_active_and_quarantined_leases_hold_each_capacity_limit() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut first = leases.create(request(), Instant::now()).await.unwrap();
    backend.faults.create_started.notified().await;
    for req in [
        CreateLease {
            cpu_millis: 1001,
            ..request()
        },
        CreateLease {
            memory_mib: 1025,
            ..request()
        },
    ] {
        assert!(matches!(
            leases.create(req, Instant::now()).await,
            Err(CreateError::Capacity)
        ));
    }
    gate.add_permits(2);
    let created = first.ready().await.unwrap();
    first.delivered();
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::Failed);
    leases
        .delete_lease(created.identity.lease_id)
        .await
        .unwrap();
    wait_for_slots(&leases, 1, 1).await;
    let health = leases.health().await;
    assert_eq!(health.quarantined_slots, 1);
    assert_eq!(health.free_slots, 1);
    assert_eq!(health.free_cpu_millis, 1000);
    assert_eq!(health.free_memory_mib, 1024);

    for req in [
        CreateLease {
            cpu_millis: 1001,
            ..request()
        },
        CreateLease {
            memory_mib: 1025,
            ..request()
        },
    ] {
        assert!(matches!(
            leases.create(req, Instant::now()).await,
            Err(CreateError::Capacity)
        ));
    }
    create(
        &leases,
        CreateLease {
            cpu_millis: 1,
            memory_mib: 1,
            ..request()
        },
    )
    .await;
    assert!(matches!(
        leases
            .create(
                CreateLease {
                    cpu_millis: 1,
                    memory_mib: 1,
                    ..request()
                },
                Instant::now(),
            )
            .await,
        Err(CreateError::Capacity)
    ));
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn worker_deadline_includes_time_before_reservation() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let started = Instant::now();
    advance(Duration::from_millis(300)).await;
    let mut pending = leases
        .create(
            CreateLease {
                remaining_deadline_ms: 1000,
                ..request()
            },
            started,
        )
        .await
        .unwrap();
    pending.ready().await.unwrap();
    pending.delivered();
    advance(Duration::from_millis(699)).await;
    wait_for_slots(&leases, 1, 0).await;
    assert!(backend.faults.remove_calls.lock().await.is_empty());
    advance(Duration::from_millis(1)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(matches!(
        leases
            .create(
                CreateLease {
                    remaining_deadline_ms: 1000,
                    ..request()
                },
                started
            )
            .await,
        Err(CreateError::Revoked)
    ));
    leases.shutdown().await.unwrap();
}
