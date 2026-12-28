use super::*;

#[tokio::test]
async fn workspace_route_is_bound_to_the_attached_lease() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    let created = create(&leases, request()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let id = created.identity.lease_id;
    let path = format!("{LEASES_PATH}/{id}/workspace");
    assert_eq!(control.call("GET", &path, true, "").await.0, 409);
    let (status, attachment) = control.upgrade(id, created.attachment).await;
    assert_eq!(status, 101);
    let mut oversized = UnixStream::connect(&control.path).await.unwrap();
    oversized
        .write_all(
            format!(
                "PUT {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\n\
                 Content-Type: application/x-tar\r\nContent-Length: {}\r\n\r\n",
                patina_execution::workspace::MAX_WORKSPACE_BYTES + 1,
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    oversized.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 413 "));
    let exchange = |method, body| {
        let path = &path;
        let socket = &control.path;
        async move {
            let mut stream = UnixStream::connect(socket).await.unwrap();
            let message = format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\n\
                 Content-Type: application/x-tar\r\nContent-Length: {}\r\n\r\n{body}",
                str::len(body),
            );
            stream.write_all(message.as_bytes()).await.unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            response
        }
    };
    assert!(
        exchange("PUT", "archive")
            .await
            .starts_with("HTTP/1.1 204 ")
    );
    assert!(exchange("PUT", "second").await.starts_with("HTTP/1.1 409 "));
    for _ in 0..2 {
        let response = exchange("GET", "").await;
        assert!(response.starts_with("HTTP/1.1 200 "));
        assert!(response.ends_with("\r\n\r\narchive"));
    }
    assert!(exchange("PUT", "third").await.starts_with("HTTP/1.1 409 "));
    drop(attachment);
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn attachment_runs_diagnostic_once_and_worker_disconnect_releases_capacity() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let created = create(&leases, request()).await;
    let id = created.identity.lease_id;
    assert_eq!(control.upgrade(id, Uuid::now_v7()).await.0, 404);
    let (status, socket) = control.upgrade(id, created.attachment).await;
    assert_eq!(status, 101);
    assert_eq!(control.upgrade(id, created.attachment).await.0, 409);
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut client = Client::attach(
        socket,
        created.identity,
        created.execution_token.clone(),
        deadline,
        patina_execution::Limits::default(),
        1024,
    )
    .await
    .unwrap();
    let outcome = client
        .execute(Operation::Diagnostic, deadline, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome.stdout, b"runner stdout\n");
    assert_eq!(outcome.stderr, b"runner stderr\n");
    drop(client);
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    assert_eq!(control.upgrade(id, created.attachment).await.0, 404);
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[test]
fn attachment_checks_token_and_identity_before_ready_and_keeps_credentials_out_of_logs() {
    let trace = Arc::new(Mutex::new(Vec::<u8>::new()));
    let output = Arc::clone(&trace);
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || Trace(Arc::clone(&output)))
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let backend = Arc::new(FakeBackend::default());
                let leases = start(Arc::clone(&backend), limits()).await;
                let control = TestControl::start(Arc::clone(&leases)).await;
                for wrong_identity in [false, true] {
                    let created = create(&leases, request()).await;
                    let (status, socket) = control
                        .upgrade(created.identity.lease_id, created.attachment)
                        .await;
                    assert_eq!(status, 101);
                    let (read, write) = socket.into_split();
                    let mut reader = FramedRead::<_, FrameCodec<ServerMessage>>::new(
                        read,
                        FrameCodec::default(),
                    );
                    let mut writer = FramedWrite::new(write, FrameCodec::default());
                    let mut identity = created.identity;
                    let token = if wrong_identity {
                        identity.fence += 1;
                        created.execution_token.clone()
                    } else {
                        LeaseToken::new([42; 32])
                    };
                    let deadline = Instant::now() + Duration::from_secs(2);
                    send(
                        &mut writer,
                        identity,
                        ClientMessage::Hello { token },
                        deadline,
                    )
                    .await
                    .unwrap();
                    assert!(matches!(
                        receive(&mut reader, identity, deadline).await,
                        Err(patina_execution::WireError::Disconnected)
                    ));
                    wait_for_slots(&leases, 0, 0).await;
                    assert!(backend.list().await.unwrap().is_empty());
                    for token in [&created.execution_token, &LeaseToken::new([42; 32])] {
                        let encoded = serde_json::to_value(token).unwrap();
                        let output = trace.lock().unwrap();
                        let logs = std::str::from_utf8(&output).unwrap();
                        assert!(logs.contains("lease revoked"));
                        assert!(!logs.contains(encoded.as_str().unwrap()));
                        assert!(!logs.contains(TOKEN));
                    }
                }
                control.stop().await;
                leases.shutdown().await.unwrap();
            });
    });
}

#[tokio::test(start_paused = true)]
async fn attachment_closes_on_deadline_delete_runner_exit_and_handshake_timeout() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    for cause in ["deadline", "delete", "runner_exit", "handshake_timeout"] {
        let mut spec = request();
        if cause == "deadline" {
            spec.lifetime_ms = 200;
        }
        let created = create(&leases, spec).await;
        let id = created.identity.lease_id;
        let (status, mut socket) = control.upgrade(id, created.attachment).await;
        assert_eq!(status, 101);
        if cause != "handshake_timeout" {
            let (read, write) = socket.split();
            let mut writer = FramedWrite::new(write, FrameCodec::default());
            let mut reader =
                FramedRead::<_, FrameCodec<ServerMessage>>::new(read, FrameCodec::default());
            let deadline = Instant::now() + Duration::from_millis(150);
            send(
                &mut writer,
                created.identity,
                ClientMessage::Hello {
                    token: created.execution_token.clone(),
                },
                deadline,
            )
            .await
            .unwrap();
            assert!(matches!(
                receive(&mut reader, created.identity, deadline)
                    .await
                    .unwrap(),
                ServerMessage::Ready
            ));
        }
        match cause {
            "deadline" => advance(Duration::from_millis(201)).await,
            "delete" => assert_eq!(
                control
                    .call("DELETE", &format!("{LEASES_PATH}/{id}"), true, "")
                    .await
                    .0,
                204
            ),
            "runner_exit" => backend.exit(&name(id)).await,
            _ => {
                advance(patina_execution::Limits::default().handshake + Duration::from_millis(1))
                    .await;
            }
        }
        timeout(Duration::from_secs(1), socket.read_to_end(&mut Vec::new()))
            .await
            .unwrap()
            .unwrap();
        assert!(socket.write_all(b"closed").await.is_err(), "{cause}");
        wait_for_slots(&leases, 0, 0).await;
        assert!(backend.list().await.unwrap().is_empty(), "{cause}");
    }
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn renewed_lease_accepts_prepare_headroom_above_the_maximum_and_obeys_the_deadline() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let started = Instant::now();
    let mut body = control_body();
    body["heartbeat_ms"] = json!(600);
    // The worker includes preparation headroom, which may push the request
    // above this launcher's advertised maximum even when the run fits.
    body["lifetime_ms"] = json!(15_000);
    body["remaining_deadline_ms"] = json!(15_000);
    let body = body.to_string();
    let ((status, response), ()) =
        tokio::join!(control.call("POST", LEASES_PATH, true, &body), async {
            backend.faults.create_started.notified().await;
            tokio::time::sleep(Duration::from_millis(750)).await;
            gate.add_permits(1);
        });
    assert_eq!(status, 201);
    let delivered = Instant::now();
    let created: CreatedLease = serde_json::from_str(&response).unwrap();
    let (status, socket) = control
        .upgrade(created.identity.lease_id, created.attachment)
        .await;
    assert_eq!(status, 101);
    let deadline = started + Duration::from_secs(2);
    let mut client = Client::attach(
        socket,
        created.identity,
        created.execution_token,
        deadline,
        patina_execution::Limits::default(),
        1024,
    )
    .await
    .unwrap();

    assert_eq!(control.renew(created.identity, 1000, false).await.0, 401);
    assert_eq!(control.renew(created.identity, 0, true).await.0, 400);
    let request = serde_json::to_string(&RenewLease {
        application_id: created.identity.application_id,
        run_id: created.identity.run_id,
        fence: created.identity.fence,
        launcher_incarnation: created.identity.launcher_incarnation,
        extend_ms: u64::MAX,
        remaining_run_ms: Some(
            u64::try_from(
                deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis(),
            )
            .unwrap(),
        ),
    })
    .unwrap();
    let (status, response) = control
        .call(
            "POST",
            &format!("{LEASES_PATH}/{}/renew", created.identity.lease_id),
            true,
            &request,
        )
        .await;
    assert_eq!(status, 200);
    let renewed: RenewedLease = serde_json::from_str(&response).unwrap();
    assert!((900..=1250).contains(&renewed.expires_in_ms));
    let (status, response) = control.renew(created.identity, 1, true).await;
    assert_eq!(status, 200);
    let shorter: RenewedLease = serde_json::from_str(&response).unwrap();
    assert!((900..=renewed.expires_in_ms).contains(&shorter.expires_in_ms));

    tokio::time::sleep_until(delivered + Duration::from_millis(750)).await;
    let outcome = client
        .execute(Operation::Diagnostic, deadline, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome.stdout, b"runner stdout\n");

    tokio::time::sleep_until(deadline + Duration::from_millis(100)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    assert!(matches!(
        control.renew(created.identity, 600, true).await.0,
        404 | 410
    ));
    control.stop().await;
    leases.shutdown().await.unwrap();
}
