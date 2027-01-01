use super::*;

#[expect(
    clippy::too_many_lines,
    reason = "The fake launcher verifies the full lease lifecycle"
)]
async fn heartbeat_scenario(
    deadline_ms: Option<i32>,
    renewable: bool,
    statuses: &[&str],
    create_delay: Duration,
) {
    use super::capacity::LauncherCapacity;
    use serde_json::json;
    use tokio::sync::oneshot;

    const HEARTBEAT_MS: u64 = 900;
    let socket = Socket(PathBuf::from(format!("/tmp/air-worker-{}", Uuid::now_v7())));
    let listener = UnixListener::bind(&socket.0).unwrap();
    let capacity = LauncherCapacity::fixture(LauncherClient::new(socket.0.clone(), TOKEN).unwrap());
    let incarnation = Uuid::now_v7();
    let fence = RunFence {
        application_id: ApplicationId(Uuid::now_v7()),
        run_id: RunId(Uuid::now_v7()),
        fence: 7,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let (renewals_done, renewed) = oneshot::channel();
    let server = async {
        let (created, sent) = serve_heartbeat_setup(
            &listener,
            fence,
            incarnation,
            renewable.then_some(HEARTBEAT_MS),
            create_delay,
        )
        .await;
        let identity = created.identity;
        let id = identity.lease_id;
        let ready = CancellationToken::new();
        let stop = CancellationToken::new();
        let attach = serve_attachment(
            &listener,
            created,
            deadline,
            AttachmentEnd::HoldOpen {
                ready: ready.clone(),
                stop: stop.clone(),
            },
        );
        let control = async {
            ready.cancelled().await;
            for status in statuses {
                let (mut renew, length) =
                    request(&listener, &format!("POST {LEASES_PATH}/{id}/renew ")).await;
                assert!(sent.elapsed() >= Duration::from_millis(HEARTBEAT_MS) / 3);
                let mut body = vec![0; length];
                renew.read_exact(&mut body).await.unwrap();
                let body: RenewLease = serde_json::from_slice(&body).unwrap();
                assert_eq!(body.application_id, identity.application_id);
                assert_eq!(body.run_id, identity.run_id);
                assert_eq!(body.fence, identity.fence);
                assert_eq!(body.launcher_incarnation, identity.launcher_incarnation);
                assert_eq!(body.extend_ms, HEARTBEAT_MS);
                let body = match *status {
                    "200 OK" => json!({"expires_in_ms": HEARTBEAT_MS}),
                    "409 Conflict" => json!({"error": "stale_lease"}),
                    "410 Gone" => json!({"error": "lease_ended"}),
                    _ => json!({"error": "unavailable"}),
                };
                respond(renew, status, &body.to_string()).await;
            }
            renewals_done.send(()).unwrap();
            let (delete, _) = request(&listener, &format!("DELETE {LEASES_PATH}/{id} ")).await;
            respond(delete, "204 No Content", "").await;
            stop.cancel();
        };
        tokio::join!(attach, control);
    };
    let worker = async {
        let available = capacity.available().await.unwrap();
        let candidate = BoxCandidate {
            preparation_id: Uuid::now_v7(),
            identity: fence,
            budget: match deadline_ms {
                Some(ms) => BoxBudget::BeforeClaim(i64::from(ms)),
                None => BoxBudget::Until(chrono::Utc::now() + chrono::TimeDelta::hours(1)),
            },
            max_run_ms: available.hosting.max_lifetime_ms,
            network_hosts: Vec::new(),
            session_box: None,
        };
        let started = Instant::now();
        let ready = capacity
            .prepare(
                &candidate,
                available.incarnation,
                available.renewable.then_some(HEARTBEAT_MS),
                available.deadline_limited,
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        if deadline_ms.is_none() {
            let maximum = Duration::from_secs(750);
            assert!(ready.deadline >= started + maximum);
            assert!(ready.deadline <= Instant::now() + maximum);
        }
        renewed.await.unwrap();
        if statuses.last().is_some_and(|status| *status != "200 OK") {
            assert!(matches!(
                ready.wait_for_loss().await,
                ClientError::BeforeOperation(_)
            ));
            drop(ready);
        } else {
            assert!(ready.is_live().await);
            ready.release().await;
        }
        capacity.finish_cleanup().await;
    };
    tokio::time::timeout_at(deadline, async { tokio::join!(server, worker) })
        .await
        .unwrap();
}

async fn serve_heartbeat_setup(
    listener: &UnixListener,
    fence: RunFence,
    incarnation: Uuid,
    expected_heartbeat_ms: Option<u64>,
    create_delay: Duration,
) -> (CreatedLease, Instant) {
    use serde_json::{Value, json};

    let (health_socket, _) = request(listener, "GET /v1/health ").await;
    let mut health = json!({
        "launcher_incarnation": incarnation,
        "free_slots": 1,
        "free_cpu_millis": 1000,
        "free_memory_mib": 1024,
        "max_lifetime_ms": 900_000,
        "named_network": false
    });
    if expected_heartbeat_ms.is_some() {
        health["renewable"] = json!(true);
    }
    respond(health_socket, "200 OK", &health.to_string()).await;

    let (mut create, length, headers) = read_request(listener, "POST /v1/leases ").await;
    let id = headers
        .lines()
        .find_map(|line| line.strip_prefix("x-patina-lease-id: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut body = vec![0; length];
    create.read_exact(&mut body).await.unwrap();
    let wire: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        wire.get("heartbeat_ms").cloned(),
        expected_heartbeat_ms.map(|ms| json!(ms))
    );
    let created = CreatedLease {
        identity: LeaseIdentity {
            launcher_incarnation: incarnation,
            lease_id: id,
            application_id: fence.application_id.0,
            run_id: fence.run_id.0,
            fence: i64::from(fence.fence),
        },
        attachment: Uuid::new_v4(),
        execution_token: LeaseToken::new([9; 32]),
    };
    if !create_delay.is_zero() {
        tokio::time::sleep(create_delay).await;
    }
    let sent = Instant::now();
    respond(
        create,
        "201 Created",
        &serde_json::to_string(&created).unwrap(),
    )
    .await;
    (created, sent)
}

#[tokio::test]
async fn unbounded_box_uses_a_finite_lease_and_renews_it() {
    heartbeat_scenario(None, true, &["200 OK", "200 OK"], Duration::ZERO).await;
}

#[tokio::test]
async fn launcher_heartbeat_starts_after_delayed_create_and_retries() {
    heartbeat_scenario(
        Some(2_000),
        true,
        &["503 Service Unavailable", "200 OK", "200 OK"],
        Duration::from_millis(1100),
    )
    .await;
}

#[tokio::test]
async fn launcher_heartbeat_reports_stale_and_ended_leases_as_box_loss() {
    heartbeat_scenario(Some(2_000), true, &["409 Conflict"], Duration::ZERO).await;
    heartbeat_scenario(Some(2_000), true, &["410 Gone"], Duration::ZERO).await;
}

#[tokio::test]
async fn launcher_heartbeat_reports_box_loss_when_retries_do_not_extend_expiry() {
    heartbeat_scenario(
        Some(2_000),
        true,
        &["503 Service Unavailable", "503 Service Unavailable"],
        Duration::ZERO,
    )
    .await;
}

#[tokio::test]
async fn legacy_launcher_receives_no_heartbeat_field_or_renewal() {
    heartbeat_scenario(Some(2_000), false, &[], Duration::ZERO).await;
}
