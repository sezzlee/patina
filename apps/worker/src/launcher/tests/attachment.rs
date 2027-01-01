use super::*;

#[tokio::test]
async fn box_tools_dispatch_through_ready_box_and_surface_loss_once() {
    use patina_tools::{DispatchContext, DispatchOutcome, Dispatcher, box_tools::catalog};
    use serde_json::{Value, json};

    for lose_after_send in [false, true] {
        let socket = Socket(PathBuf::from(format!(
            "/tmp/air-worker-{}.sock",
            Uuid::now_v7()
        )));
        let listener = UnixListener::bind(&socket.0).unwrap();
        let capacity = capacity::LauncherCapacity::fixture(
            LauncherClient::new(socket.0.clone(), TOKEN).unwrap(),
        );
        let incarnation = Uuid::now_v7();
        let candidate = BoxCandidate {
            preparation_id: Uuid::now_v7(),
            identity: RunFence {
                application_id: ApplicationId(Uuid::now_v7()),
                run_id: RunId(Uuid::now_v7()),
                fence: 7,
            },
            budget: BoxBudget::BeforeClaim(1_000),
            max_run_ms: 30_000,
            network_hosts: vec!["example.com".to_owned()],
            session_box: None,
        };
        let shutdown = CancellationToken::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        let server = tokio::spawn(serve_reservation(
            listener,
            candidate.identity,
            incarnation,
            ReservationEnd::BoxTools { lose_after_send },
            shutdown.clone(),
            deadline,
        ));
        let ready = capacity
            .prepare(&candidate, incarnation, None, false, &shutdown)
            .await
            .unwrap();
        let tools = ready.tools(deadline);
        let catalog = catalog().unwrap();
        let mut calls = vec![("write", json!({"path":"example.txt","text":"a"}))];
        if !lose_after_send {
            calls.splice(
                0..0,
                [
                    ("read", json!({"path":"example.txt"})),
                    ("grep", json!({"pattern":"needle"})),
                    ("glob", json!({"pattern":"**"})),
                ],
            );
            calls.push(("edit", json!({"path":"example.txt","old_string":"a","new_string":"ab","expected_revision":"fixture"})));
        }
        for (name, input) in calls {
            let definition = catalog.get(name).unwrap();
            assert!(definition.accepts(&input));
            assert_eq!(definition.mutates(), matches!(name, "write" | "edit"));
            let context = DispatchContext::new(&shutdown);
            let outcome = tools.dispatch(name, &input, &context).await;
            if lose_after_send {
                assert!(matches!(outcome, DispatchOutcome::Uncertain));
                assert!(context.was_sent());
                assert_eq!(
                    ExecutionLoss::classify(&ready.wait_for_loss().await),
                    Some(ExecutionLoss::NeedsAttention)
                );
                break;
            }
            let DispatchOutcome::Succeeded(output) = outcome else {
                panic!("expected successful workspace tool output");
            };
            assert_eq!(
                serde_json::from_str::<Value>(&output.model).unwrap()["tool"],
                name
            );
            assert!(output.public_summary.is_none());
        }
        ready.release().await;
        server.await.unwrap();
    }
}

async fn serve(
    listener: UnixListener,
    identity: LeaseIdentity,
    deadline: Instant,
    end: AttachmentEnd,
) {
    let created = CreatedLease {
        identity,
        attachment: Uuid::now_v7(),
        execution_token: LeaseToken::new([41; 32]),
    };
    let (mut socket, length) = request(&listener, "POST /v1/leases ").await;
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.unwrap();
    let lease: CreateLease = serde_json::from_slice(&body).unwrap();
    assert_eq!(lease.run_id, identity.run_id);
    assert_eq!(lease.fence, identity.fence);
    let body = serde_json::to_string(&created).unwrap();
    socket
        .write_all(
            format!(
                "HTTP/1.1 201 Created\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    drop(socket);
    serve_attachment(&listener, created, deadline, end).await;
    let (mut socket, _) = request(
        &listener,
        &format!("DELETE {LEASES_PATH}/{} ", identity.lease_id),
    )
    .await;
    socket
        .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
}

#[tokio::test]
async fn launcher_client_classifies_loss_at_execution_boundaries() {
    use AttachmentEnd::{AfterAccepted, AfterResult, BeforeAccepted, Handshake, Idle};

    for loss in [Handshake, Idle, BeforeAccepted, AfterAccepted, AfterResult] {
        let deadline = Instant::now() + Duration::from_secs(5);
        let socket = Socket(PathBuf::from(format!(
            "/tmp/air-worker-{}.sock",
            Uuid::now_v7()
        )));
        let listener = UnixListener::bind(&socket.0).unwrap();
        let client = LauncherClient::new(socket.0.clone(), TOKEN).unwrap();
        let identity = LeaseIdentity {
            launcher_incarnation: Uuid::now_v7(),
            lease_id: Uuid::now_v7(),
            application_id: Uuid::now_v7(),
            run_id: Uuid::now_v7(),
            fence: 42,
        };
        let lease = CreateLease {
            application_id: identity.application_id,
            run_id: identity.run_id,
            fence: identity.fence,
            template_digest: "test-template".to_owned(),
            network_hosts: Vec::new(),
            cpu_millis: 1000,
            memory_mib: 256,
            lifetime_ms: 5000,
            remaining_deadline_ms: 5000,
            heartbeat_ms: None,
        };
        let server = tokio::spawn(serve(listener, identity, deadline, loss.clone()));
        let created = client.create(lease, deadline).await.unwrap();
        let attachment = client.attach(created, deadline, 1024).await;
        if matches!(loss, Handshake) {
            assert_eq!(
                attachment.err().unwrap().startup_loss_disposition(),
                Some(ExecutionLoss::Requeue)
            );
        } else {
            let mut attachment = attachment.unwrap();
            let error = if matches!(loss, Idle) {
                attachment.wait_for_loss().await
            } else {
                let result = attachment
                    .execute(Operation::Diagnostic, deadline, &CancellationToken::new())
                    .await;
                if matches!(loss, AfterResult) {
                    result.unwrap();
                    let error = attachment.wait_for_loss().await;
                    assert!(matches!(error, ClientError::AfterOperation(_)));
                    error
                } else {
                    let error = result.unwrap_err();
                    assert!(matches!(
                        error,
                        ClientError::UnknownOutcome {
                            operation_id: 1,
                            ..
                        }
                    ));
                    error
                }
            };
            let expected = if matches!(loss, Idle) {
                ExecutionLoss::Requeue
            } else {
                ExecutionLoss::NeedsAttention
            };
            assert_eq!(ExecutionLoss::classify(&error), Some(expected), "{loss:?}");
        }
        client.delete(identity.lease_id, deadline).await.unwrap();
        server.await.unwrap();
    }
}
