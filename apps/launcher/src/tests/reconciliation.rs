use super::*;

async fn sweep(backend: &FakeBackend) {
    let calls = backend.faults.list_calls.load(Ordering::Relaxed);
    advance(RECONCILE_INTERVAL).await;
    for _ in 0..1000 {
        yield_now().await;
        if backend.faults.list_calls.load(Ordering::Relaxed) > calls {
            return;
        }
    }
    panic!("runtime reconciliation did not list the backend");
}

#[test]
fn reconciliation_charges_a_late_box_until_removal_and_logs_outcomes() {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let output = Arc::clone(&trace);
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || Trace(Arc::clone(&output)))
        .finish();
    let id = tracing::subscriber::with_default(subscriber, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let backend = Arc::new(FakeBackend::default());
                let leases = start(
                    Arc::clone(&backend),
                    Limits {
                        cpu_millis: 750,
                        memory_mib: 768,
                        ..limits()
                    },
                )
                .await;
                let created = create(
                    &leases,
                    CreateLease {
                        cpu_millis: 500,
                        memory_mib: 512,
                        ..request()
                    },
                )
                .await;
                let id = created.identity.lease_id;
                let orphan = name(id);
                leases.delete_lease(id).await.unwrap();
                wait_for_slots(&leases, 0, 0).await;
                assert!(backend.list().await.unwrap().is_empty());
                backend.seed(orphan.clone()).await;

                sweep(&backend).await;
                let health = leases.health().await;
                assert_eq!(health.reserved_slots, 0);
                assert_eq!(health.quarantined_slots, 1);
                assert_eq!(health.free_slots, 1);
                assert_eq!(health.free_cpu_millis, 0);
                assert_eq!(health.free_memory_mib, 0);
                assert_eq!(
                    backend.faults.remove_calls.lock().await.as_slice(),
                    std::slice::from_ref(&orphan)
                );
                assert!(matches!(
                    leases
                        .create(
                            CreateLease {
                                cpu_millis: 500,
                                memory_mib: 512,
                                ..request()
                            },
                            Instant::now(),
                        )
                        .await,
                    Err(CreateError::Capacity)
                ));
                backend
                    .faults
                    .removes
                    .lock()
                    .await
                    .push_back(RemoveFault::Failed);
                sweep(&backend).await;
                assert_eq!(
                    *backend.faults.remove_calls.lock().await,
                    [orphan.clone(), orphan.clone()]
                );
                assert_eq!(leases.health().await.quarantined_slots, 1);
                assert_eq!(backend.list().await.unwrap(), [orphan]);
                sweep(&backend).await;
                let health = leases.health().await;
                assert_eq!(health.quarantined_slots, 0);
                assert_eq!(health.free_slots, 2);
                assert_eq!(health.free_cpu_millis, 750);
                assert_eq!(health.free_memory_mib, 768);
                assert!(backend.list().await.unwrap().is_empty());
                leases.shutdown().await.unwrap();
                id
            })
    });
    let lines = String::from_utf8(trace.lock().unwrap().clone()).unwrap();
    for outcome in ["orphan_remove_failed", "orphan_reaped"] {
        assert!(lines.lines().any(|line| {
            line.contains(&format!("lease_id={id}"))
                && line.contains(&format!("outcome=\"{outcome}\""))
        }));
    }
    assert!(!lines.contains(&name(id)));
}

#[tokio::test(start_paused = true)]
async fn reconciliation_preserves_in_flight_reservations_and_foreign_boxes() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases.create(request(), Instant::now()).await.unwrap();
    backend.faults.create_started.notified().await;
    let in_flight = name(pending.id());
    let foreign = format!(
        "{}{}",
        Deployment::parse("other").unwrap().box_prefix(),
        Uuid::now_v7()
    );
    backend.seed(in_flight.clone()).await;
    backend.seed(foreign.clone()).await;

    for _ in 0..2 {
        sweep(&backend).await;
        let health = leases.health().await;
        assert_eq!((health.reserved_slots, health.quarantined_slots), (1, 0));
    }
    assert!(backend.faults.remove_calls.lock().await.is_empty());
    let names = backend.list().await.unwrap();
    assert!(names.contains(&in_flight) && names.contains(&foreign));

    assert!(matches!(pending.ready().await, Err(CreateError::Revoked)));
    gate.add_permits(1);
    wait_for_slots(&leases, 0, 0).await;
    leases.shutdown().await.unwrap();
    assert_eq!(backend.list().await.unwrap(), [foreign]);
}

#[tokio::test(start_paused = true)]
async fn reconciliation_preserves_warm_slots() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(
        Arc::clone(&backend),
        Limits {
            slots: 1,
            warm_slots: 1,
            ..limits()
        },
    )
    .await;
    let first = create(&leases, request()).await;
    let cold = name(first.identity.lease_id);
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    warm::wait_for_warm(&leases, 1, 0).await;
    let warm = backend.faults.warm_creates.lock().await[0].clone();

    for _ in 0..2 {
        sweep(&backend).await;
        let health = leases.health().await;
        assert_eq!((health.warm_slots, health.quarantined_slots), (1, 0));
    }
    assert_eq!(*backend.faults.remove_calls.lock().await, [cold]);
    assert_eq!(backend.list().await.unwrap(), [warm]);

    let orphan = name(Uuid::now_v7());
    backend.seed(orphan).await;
    sweep(&backend).await;
    let health = leases.health().await;
    assert_eq!((health.warm_slots, health.quarantined_slots), (1, 1));
    assert_eq!(health.free_slots, 0);
    assert!(matches!(
        leases.create(request(), Instant::now()).await,
        Err(CreateError::Capacity)
    ));
    sweep(&backend).await;
    assert_eq!(leases.health().await.free_slots, 1);
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn reconciliation_keeps_its_charge_and_sighting_when_inventory_fails() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    yield_now().await;
    let orphan = name(Uuid::now_v7());
    backend.seed(orphan.clone()).await;

    sweep(&backend).await;
    assert_eq!(leases.health().await.quarantined_slots, 1);
    backend.faults.fail_list.store(true, Ordering::Relaxed);
    sweep(&backend).await;
    let health = leases.health().await;
    assert_eq!(health.quarantined_slots, 1);
    assert_eq!(health.free_slots, 1);
    assert_eq!(health.free_cpu_millis, 1000);
    assert_eq!(health.free_memory_mib, 1024);
    assert!(backend.faults.remove_calls.lock().await.is_empty());

    backend.faults.fail_list.store(false, Ordering::Relaxed);
    sweep(&backend).await;
    assert_eq!(*backend.faults.remove_calls.lock().await, [orphan]);
    assert_eq!(leases.health().await.quarantined_slots, 0);
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}
