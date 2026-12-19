use std::sync::atomic::Ordering;

use super::*;

pub(super) async fn wait_for_warm(leases: &Leases, waiting: usize, quarantined: usize) {
    timeout(Duration::from_secs(5), async {
        loop {
            let health = leases.health().await;
            if health.warm_slots == waiting && health.quarantined_slots == quarantined {
                return;
            }
            yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn health_probe_fills_before_first_lease_and_replaces_a_changed_shape_within_caps() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(
        Arc::clone(&backend),
        Limits {
            warm_slots: 2,
            ..limits()
        },
    )
    .await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    for (memory, count) in [(1536, 1), (1024, 2)] {
        let auth = format!(
            "Authorization: Bearer {TOKEN}\r\nx-patina-template-digest: {DIGEST}\r\nx-patina-cpu-millis: 1000\r\nx-patina-memory-mib: {memory}\r\n"
        );
        let mut stream = control.send("GET", "/v1/health", &auth, "").await;
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "));
        wait_for_warm(&leases, count, 0).await;
        let sample = leases.health().await.capacity;
        assert_eq!(
            sample.reserved_memory_mib,
            memory * u32::try_from(count).unwrap()
        );
        assert_eq!(backend.list().await.unwrap().len(), count);
    }
    let first = create(&leases, request()).await;
    assert_eq!(backend.faults.promotions.lock().await.len(), 1);
    assert!(backend.faults.cold_creates.lock().await.is_empty());
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn warm_pool_starts_cold_counts_against_caps_and_hands_out_a_box_once() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(
        Arc::clone(&backend),
        Limits {
            warm_slots: 2,
            ..limits()
        },
    )
    .await;
    assert!(backend.list().await.unwrap().is_empty());
    let first = create(&leases, request()).await;
    wait_for_warm(&leases, 1, 0).await;
    let warm_name = backend.faults.warm_creates.lock().await[0].clone();
    assert_eq!(backend.list().await.unwrap().len(), 2);
    assert_eq!(leases.health().await.free_slots, 1);
    let second = create(&leases, request()).await;
    assert_eq!(
        backend.faults.promotions.lock().await.as_slice(),
        std::slice::from_ref(&warm_name)
    );
    assert_eq!(backend.faults.cold_creates.lock().await.len(), 1);
    assert!(matches!(
        leases.create(request(), Instant::now()).await,
        Err(CreateError::Capacity)
    ));
    assert_eq!(leases.health().await.free_slots, 0);
    leases.delete_lease(second.identity.lease_id).await.unwrap();
    wait_for_slots(&leases, 1, 0).await;
    assert!(!backend.list().await.unwrap().contains(&warm_name));
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    leases.shutdown().await.unwrap();
    assert!(backend.list().await.unwrap().is_empty());
}

#[tokio::test]
async fn warm_pool_retires_the_old_shape_before_making_room_for_a_cold_box() {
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
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    wait_for_warm(&leases, 1, 0).await;
    let warm_name = backend.faults.warm_creates.lock().await[0].clone();
    let replacement = create(
        &leases,
        CreateLease {
            memory_mib: 512,
            ..request()
        },
    )
    .await;
    assert!(backend.faults.promotions.lock().await.is_empty());
    assert_eq!(backend.faults.cold_creates.lock().await.len(), 2);
    assert!(!backend.list().await.unwrap().contains(&warm_name));
    leases
        .delete_lease(replacement.identity.lease_id)
        .await
        .unwrap();
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn warm_pool_removes_an_exited_waiter_before_creating_cold_at_capacity() {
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
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    wait_for_warm(&leases, 1, 0).await;
    let warm_name = backend.faults.warm_creates.lock().await[0].clone();
    backend.exit(&warm_name).await;

    let second = create(&leases, request()).await;
    assert!(backend.faults.promotions.lock().await.is_empty());
    assert_eq!(backend.faults.cold_creates.lock().await.len(), 2);
    assert!(!backend.list().await.unwrap().contains(&warm_name));

    leases.delete_lease(second.identity.lease_id).await.unwrap();
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn warm_pool_replaces_a_policy_mismatch_with_a_cold_box() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(
        Arc::clone(&backend),
        Limits {
            warm_slots: 1,
            ..limits()
        },
    )
    .await;
    let first = create(&leases, request()).await;
    wait_for_warm(&leases, 1, 0).await;
    let warm_name = backend.faults.warm_creates.lock().await[0].clone();
    backend.faults.fail_promotion.store(true, Ordering::Relaxed);
    let second = create(&leases, request()).await;
    assert!(
        backend
            .faults
            .remove_calls
            .lock()
            .await
            .contains(&warm_name)
    );
    assert_eq!(backend.faults.cold_creates.lock().await[1], warm_name);
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    leases.delete_lease(second.identity.lease_id).await.unwrap();
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn warm_pool_quarantine_retains_capacity_and_retries_on_the_next_lease() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(
        Arc::clone(&backend),
        Limits {
            warm_slots: 1,
            ..limits()
        },
    )
    .await;
    let first = create(&leases, request()).await;
    wait_for_warm(&leases, 1, 0).await;
    let name = backend.faults.warm_creates.lock().await[0].clone();
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::Failed);
    backend.exit(&name).await;
    wait_for_warm(&leases, 0, 1).await;
    let health = leases.health().await;
    assert_eq!(
        (
            health.free_slots,
            health.free_cpu_millis,
            health.free_memory_mib
        ),
        (0, 0, 0)
    );
    let second = create(&leases, request()).await;
    assert!(backend.faults.promotions.lock().await.is_empty());
    assert_eq!(
        backend
            .faults
            .remove_calls
            .lock()
            .await
            .iter()
            .filter(|removed| **removed == name)
            .count(),
        2
    );
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    leases.delete_lease(second.identity.lease_id).await.unwrap();
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn warm_pool_retries_quarantined_promotion_at_shutdown() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(
        Arc::clone(&backend),
        Limits {
            warm_slots: 1,
            ..limits()
        },
    )
    .await;
    let first = create(&leases, request()).await;
    wait_for_warm(&leases, 1, 0).await;
    let name = backend.faults.warm_creates.lock().await[0].clone();
    backend.faults.fail_promotion.store(true, Ordering::Relaxed);
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::Failed);
    let mut pending = leases.create(request(), Instant::now()).await.unwrap();
    assert!(matches!(pending.ready().await, Err(CreateError::Backend)));
    wait_for_warm(&leases, 0, 1).await;
    assert!(backend.list().await.unwrap().contains(&name));
    assert_eq!(backend.faults.cold_creates.lock().await.len(), 1);
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    leases.shutdown().await.unwrap();
    assert!(backend.list().await.unwrap().is_empty());
}

#[tokio::test]
async fn warm_pool_does_not_retry_a_failed_premake_until_another_lease() {
    let backend = Arc::new(FakeBackend::default());
    backend.faults.fail_prewarm.store(true, Ordering::Relaxed);
    let leases = start(
        Arc::clone(&backend),
        Limits {
            warm_slots: 1,
            ..limits()
        },
    )
    .await;
    let first = create(&leases, request()).await;
    timeout(
        Duration::from_secs(2),
        backend.faults.remove_attempted.notified(),
    )
    .await
    .unwrap();
    wait_for_warm(&leases, 0, 0).await;
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    wait_for_slots(&leases, 0, 0).await;
    assert_eq!(backend.faults.warm_creates.lock().await.len(), 1);
    backend.faults.fail_prewarm.store(false, Ordering::Relaxed);
    let second = create(&leases, request()).await;
    wait_for_warm(&leases, 1, 0).await;
    assert_eq!(backend.faults.warm_creates.lock().await.len(), 2);
    leases.delete_lease(second.identity.lease_id).await.unwrap();
    leases.shutdown().await.unwrap();
}
