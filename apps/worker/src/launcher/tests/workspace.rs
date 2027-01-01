use super::*;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "The fake launcher verifies both workspace transfer directions"
)]
async fn workspace_transfer_uses_the_attached_lease_and_bounds_both_directions() {
    use capacity::LauncherCapacity;
    use hyper::body::Bytes;
    use patina_execution::workspace::{Builder, MAX_WORKSPACE_BYTES, WORKSPACE_CONTENT_TYPE};

    let socket = Socket(PathBuf::from(format!(
        "/tmp/air-ws-{}.sock",
        Uuid::now_v7()
    )));
    let listener = UnixListener::bind(&socket.0).unwrap();
    let capacity = LauncherCapacity::fixture(LauncherClient::new(socket.0.clone(), TOKEN).unwrap());
    let incarnation = Uuid::now_v7();
    let candidate = BoxCandidate {
        preparation_id: Uuid::now_v7(),
        identity: RunFence {
            application_id: ApplicationId(Uuid::now_v7()),
            run_id: RunId(Uuid::now_v7()),
            fence: 1,
        },
        budget: BoxBudget::BeforeClaim(1_000),
        max_run_ms: 30_000,
        network_hosts: Vec::new(),
        session_box: None,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let archive = Bytes::from(Builder::default().finish());
    let expected = archive.clone();
    let server = tokio::spawn(async move {
        let (socket, _) = request(&listener, "GET /v1/health ").await;
        respond(
            socket,
            "200 OK",
            &serde_json::json!({
                "launcher_incarnation": incarnation, "free_slots": 1, "free_cpu_millis": 1000,
                "free_memory_mib": 1024, "max_lifetime_ms": 180_000, "named_network": false,
                "renewable": true, "deadline_limited": true
            })
            .to_string(),
        )
        .await;
        let (mut stream, length, headers) = read_request(&listener, "POST /v1/leases ").await;
        let id = headers
            .lines()
            .find_map(|line| line.strip_prefix("x-patina-lease-id: "))
            .and_then(|id| Uuid::parse_str(id).ok())
            .unwrap();
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        let lease: CreateLease = serde_json::from_slice(&body).unwrap();
        let created = CreatedLease {
            identity: LeaseIdentity {
                launcher_incarnation: incarnation,
                lease_id: id,
                application_id: lease.application_id,
                run_id: lease.run_id,
                fence: lease.fence,
            },
            attachment: Uuid::new_v4(),
            execution_token: LeaseToken::new([9; 32]),
        };
        let body = serde_json::to_string(&created).unwrap();
        stream
            .write_all(
                format!(
                    "HTTP/1.1 201 Created\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        drop(stream);
        serve_attachment(&listener, created, deadline, AttachmentEnd::AfterResult).await;
        let path = format!("{LEASES_PATH}/{id}/workspace");
        let (mut put, length, headers) = read_request(&listener, &format!("PUT {path} ")).await;
        assert!(headers.contains(&format!("content-type: {WORKSPACE_CONTENT_TYPE}")));
        let mut received = vec![0; length];
        put.read_exact(&mut received).await.unwrap();
        assert_eq!(received, expected);
        put.write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        drop(put);
        let (mut get, _) = request(&listener, &format!("GET {path} ")).await;
        get.write_all(format!(
            "HTTP/1.1 200 OK\r\nContent-Type: {WORKSPACE_CONTENT_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", MAX_WORKSPACE_BYTES + 1
        ).as_bytes()).await.unwrap();
        drop(get);
        let (mut release, _) = request(&listener, &format!("DELETE {LEASES_PATH}/{id} ")).await;
        release
            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    });
    let availability = capacity.available().await.unwrap();
    assert!(availability.session_host.is_none());
    let ready = capacity
        .prepare(
            &candidate,
            availability.incarnation,
            None,
            false,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(matches!(
        ready
            .restore_workspace(deadline, async {
                Ok::<_, LauncherError>(Bytes::from(vec![0; MAX_WORKSPACE_BYTES + 1]))
            })
            .await,
        Err(LauncherError::Request),
    ));
    ready
        .restore_workspace(deadline, async { Ok::<_, LauncherError>(archive) })
        .await
        .unwrap();
    assert!(ready.export_workspace(deadline).await.is_err());
    ready.release().await;
    capacity.finish_cleanup().await;
    tokio::time::timeout_at(deadline, server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn matching_session_box_workspace_skips_loading_and_uploading_the_archive() {
    let socket = Socket(PathBuf::from(format!(
        "/tmp/air-reuse-{}.sock",
        Uuid::now_v7()
    )));
    let listener = UnixListener::bind(&socket.0).unwrap();
    let launcher = LauncherClient::new(socket.0.clone(), TOKEN).unwrap();
    let id = Uuid::now_v7();
    let deadline = Instant::now() + Duration::from_secs(3);
    let server = async {
        let path = format!("POST {SESSION_BOX_LEASES_PATH}/{id}/reuse-workspace ");
        let (socket, _) = request(&listener, &path).await;
        respond(socket, "204 No Content", "").await;
    };
    let worker = async {
        let info = SessionBoxInfo {
            name: "session-box".to_owned(),
            policy_digest: "policy".to_owned(),
            restarted: true,
        };
        launcher
            .restore_workspace(id, Some(&info), deadline, async {
                Err::<Bytes, _>(LauncherError::Request)
            })
            .await
            .unwrap();
    };
    tokio::time::timeout_at(deadline, async { tokio::join!(server, worker) })
        .await
        .unwrap();
}
