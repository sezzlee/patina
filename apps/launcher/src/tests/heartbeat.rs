use super::*;

#[tokio::test(start_paused = true)]
async fn stale_renewals_leave_the_initial_heartbeat_expiry_in_place() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let created = create(
        &leases,
        CreateLease {
            heartbeat_ms: Some(600),
            ..request()
        },
    )
    .await;
    let identity = created.identity;
    for stale in [
        LeaseIdentity {
            fence: identity.fence + 1,
            ..identity
        },
        LeaseIdentity {
            launcher_incarnation: Uuid::new_v4(),
            ..identity
        },
        LeaseIdentity {
            run_id: Uuid::now_v7(),
            ..identity
        },
        LeaseIdentity {
            application_id: Uuid::now_v7(),
            ..identity
        },
    ] {
        let (status, response) = control.renew(stale, 20_000, true).await;
        assert_eq!(status, 409);
        assert_eq!(
            serde_json::from_str::<Value>(&response).unwrap()["error"],
            "stale_lease"
        );
    }
    advance(Duration::from_millis(650)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn unrenewed_lease_expires_after_delivery_and_legacy_lease_keeps_its_original_expiry() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases
        .create(
            CreateLease {
                heartbeat_ms: Some(600),
                ..request()
            },
            Instant::now(),
        )
        .await
        .unwrap();
    backend.faults.create_started.notified().await;
    advance(Duration::from_millis(750)).await;
    gate.add_permits(2);
    pending.ready().await.unwrap();
    pending.delivered();
    let legacy = create(
        &leases,
        CreateLease {
            lifetime_ms: 2000,
            ..request()
        },
    )
    .await;
    advance(Duration::from_millis(550)).await;
    wait_for_slots(&leases, 2, 0).await;
    assert_eq!(backend.list().await.unwrap().len(), 2);
    advance(Duration::from_millis(100)).await;
    wait_for_slots(&leases, 1, 0).await;
    assert_eq!(
        backend.list().await.unwrap(),
        vec![name(legacy.identity.lease_id)]
    );
    advance(Duration::from_millis(1400)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}
