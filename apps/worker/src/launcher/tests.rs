use std::{fs, time::Duration};

use patina_contracts::{ApplicationId, RunId};
use patina_execution::{
    ClientMessage, DIAGNOSTIC_STDERR, DIAGNOSTIC_STDOUT, FrameCodec, LeaseIdentity, LeaseToken,
    Operation, OperationOutcome, OutputChunk, ServerMessage, receive, send,
};
use patina_store::{box_capacity::BoxCandidate, execution::RunFence};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
};
use tokio_util::{
    codec::{FramedRead, FramedWrite},
    sync::CancellationToken,
};

use super::*;

const TOKEN: &str = "worker-test-control-token";

struct Socket(PathBuf);

impl Drop for Socket {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

async fn read_request(
    listener: &UnixListener,
    method_and_path: &str,
) -> (BufReader<UnixStream>, usize, String) {
    let mut socket = BufReader::new(listener.accept().await.unwrap().0);
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert_ne!(socket.read_line(&mut headers).await.unwrap(), 0);
    }
    assert!(headers.starts_with(method_and_path));
    assert!(headers.contains(&format!("authorization: Bearer {TOKEN}\r\n")));
    let length = headers
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .map_or(0, |value| value.parse::<usize>().unwrap());
    (socket, length, headers)
}

async fn request(listener: &UnixListener, method_and_path: &str) -> (BufReader<UnixStream>, usize) {
    let (socket, length, _) = read_request(listener, method_and_path).await;
    (socket, length)
}

#[derive(Clone, Debug)]
enum AttachmentEnd {
    Handshake,
    Idle,
    BeforeAccepted,
    AfterAccepted,
    AfterResult,
    HoldOpen {
        ready: CancellationToken,
        stop: CancellationToken,
    },
    BoxTools {
        lose_after_send: bool,
    },
    DiagnosticFailure(OperationOutcome),
    InvalidDiagnosticOutput,
    ShutdownDuringDiagnostic(CancellationToken),
}

#[derive(Clone)]
enum ReservationEnd {
    ClaimLost,
    RunFinished,
    BoxTools { lose_after_send: bool },
    AttachFailed,
    LeaseLost,
    WorkerShutdown,
    DiagnosticFailure(OperationOutcome),
    InvalidDiagnosticOutput,
    LostDuringDiagnostic,
    ShutdownDuringDiagnostic,
}

async fn serve_reservation(
    listener: UnixListener,
    candidate: RunFence,
    incarnation: Uuid,
    end: ReservationEnd,
    stop: CancellationToken,
    deadline: Instant,
) {
    use ReservationEnd::{
        AttachFailed, ClaimLost, DiagnosticFailure, InvalidDiagnosticOutput, LeaseLost,
        LostDuringDiagnostic, RunFinished, ShutdownDuringDiagnostic, WorkerShutdown,
    };

    let (mut socket, length, headers) = read_request(&listener, "POST /v1/leases ").await;
    let id = headers
        .lines()
        .find_map(|line| line.strip_prefix("x-patina-lease-id: "))
        .and_then(|id| Uuid::parse_str(id).ok())
        .unwrap();
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.unwrap();
    let lease: CreateLease = serde_json::from_slice(&body).unwrap();
    assert_eq!(lease.fence, i64::from(candidate.fence));
    assert_eq!(lease.run_id, candidate.run_id.0);
    assert_eq!(lease.network_hosts, ["example.com"]);
    if matches!(end, WorkerShutdown) {
        stop.cancel();
    } else {
        let created = CreatedLease {
            identity: LeaseIdentity {
                launcher_incarnation: incarnation,
                lease_id: id,
                application_id: lease.application_id,
                run_id: lease.run_id,
                fence: lease.fence,
            },
            attachment: Uuid::new_v4(),
            execution_token: LeaseToken::new([41; 32]),
        };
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
        let attachment_end = match end {
            AttachFailed => AttachmentEnd::Handshake,
            DiagnosticFailure(outcome) => AttachmentEnd::DiagnosticFailure(outcome),
            InvalidDiagnosticOutput => AttachmentEnd::InvalidDiagnosticOutput,
            LostDuringDiagnostic => AttachmentEnd::AfterAccepted,
            ShutdownDuringDiagnostic => AttachmentEnd::ShutdownDuringDiagnostic(stop),
            ReservationEnd::BoxTools { lose_after_send } => {
                AttachmentEnd::BoxTools { lose_after_send }
            }
            ClaimLost | RunFinished | LeaseLost | WorkerShutdown => AttachmentEnd::AfterResult,
        };
        serve_attachment(&listener, created, deadline, attachment_end).await;
    }
    let (mut release, _) = request(&listener, &format!("DELETE /v1/leases/{id} ")).await;
    release
        .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
}

#[tokio::test]
async fn preclaim_box_reservations_request_release_on_every_exit() {
    use ReservationEnd::{
        AttachFailed, ClaimLost, DiagnosticFailure, InvalidDiagnosticOutput, LeaseLost,
        LostDuringDiagnostic, RunFinished, ShutdownDuringDiagnostic, WorkerShutdown,
    };
    use capacity::LauncherCapacity;

    for end in [
        ClaimLost,
        RunFinished,
        AttachFailed,
        LeaseLost,
        WorkerShutdown,
        DiagnosticFailure(OperationOutcome::StartFailed),
        DiagnosticFailure(OperationOutcome::Exited { code: 1 }),
        DiagnosticFailure(OperationOutcome::TimedOut),
        InvalidDiagnosticOutput,
        LostDuringDiagnostic,
        ShutdownDuringDiagnostic,
    ] {
        let socket = Socket(PathBuf::from(format!(
            "/tmp/air-worker-{}.sock",
            Uuid::now_v7()
        )));
        let listener = UnixListener::bind(&socket.0).unwrap();
        let capacity =
            LauncherCapacity::fixture(LauncherClient::new(socket.0.clone(), TOKEN).unwrap());
        let incarnation = Uuid::now_v7();
        let candidate = BoxCandidate {
            preparation_id: Uuid::now_v7(),
            identity: RunFence {
                application_id: ApplicationId(Uuid::now_v7()),
                run_id: RunId(Uuid::now_v7()),
                fence: 7,
            },
            deadline_ms: Some(1_000),
            execution_deadline_at: None,
            network_hosts: vec!["example.com".to_owned()],
            session_box: None,
        };
        let shutdown = CancellationToken::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        let server = tokio::spawn(serve_reservation(
            listener,
            candidate.identity,
            incarnation,
            end.clone(),
            shutdown.clone(),
            deadline,
        ));
        let prepared = tokio::time::timeout_at(
            deadline,
            capacity.prepare(&candidate, incarnation, None, false, &shutdown),
        )
        .await
        .unwrap();
        match end {
            ClaimLost => drop(prepared.unwrap()),
            RunFinished => prepared.unwrap().release().await,
            LeaseLost => {
                let ready = prepared.unwrap();
                let loss = tokio::time::timeout_at(deadline, ready.wait_for_loss())
                    .await
                    .unwrap();
                assert_eq!(ExecutionLoss::classify(&loss), Some(ExecutionLoss::Requeue));
                assert!(!ready.is_live().await);
                ready.release().await;
            }
            AttachFailed => assert!(prepared.is_err()),
            WorkerShutdown | ShutdownDuringDiagnostic => {
                assert!(matches!(prepared, Err(LauncherError::Revoked)));
            }
            DiagnosticFailure(OperationOutcome::TimedOut) => {
                assert!(matches!(prepared, Err(LauncherError::Timeout)));
            }
            DiagnosticFailure(_) | InvalidDiagnosticOutput | LostDuringDiagnostic => {
                assert!(matches!(prepared, Err(LauncherError::Diagnostic)));
            }
            ReservationEnd::BoxTools { .. } => unreachable!(),
        }
        capacity.finish_cleanup().await;
        tokio::time::timeout_at(deadline, server)
            .await
            .unwrap()
            .unwrap();
    }
}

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
        deadline_ms: Some(1000),
        execution_deadline_at: None,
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
    let candidate = BoxCandidate {
        preparation_id: Uuid::now_v7(),
        identity: RunFence {
            application_id: ApplicationId(Uuid::now_v7()),
            run_id: RunId(Uuid::now_v7()),
            fence: 7,
        },
        deadline_ms,
        execution_deadline_at: None,
        network_hosts: Vec::new(),
        session_box: None,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let (renewals_done, renewed) = oneshot::channel();
    let server = async {
        let (created, sent) = serve_heartbeat_setup(
            &listener,
            candidate.identity,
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
            let remaining = ready.deadline.saturating_duration_since(Instant::now());
            assert!((Duration::from_mins(10)..=Duration::from_mins(13)).contains(&remaining));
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

async fn respond(mut socket: BufReader<UnixStream>, status: &str, body: &str) {
    socket
        .write_all(
            format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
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

async fn serve_attachment(
    listener: &UnixListener,
    lease: CreatedLease,
    deadline: Instant,
    end: AttachmentEnd,
) {
    let lease_id = lease.identity.lease_id;
    let path = format!(
        "GET {LEASES_PATH}/{lease_id}/attachments/{} ",
        lease.attachment
    );
    let (mut socket, _) = request(listener, &path).await;
    socket.write_all(
        format!("HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: {ATTACHMENT_PROTOCOL}\r\n\r\n")
            .as_bytes(),
    ).await.unwrap();
    let (read, write) = tokio::io::split(socket);
    let mut reader = FramedRead::<_, FrameCodec<ClientMessage>>::new(read, FrameCodec::default());
    let mut writer = FramedWrite::new(write, FrameCodec::default());
    let identity = lease.identity;
    assert!(matches!(
        receive(&mut reader, identity, deadline).await.unwrap(),
        ClientMessage::Hello { token } if lease.execution_token.matches(&token)
    ));
    if matches!(end, AttachmentEnd::Handshake) {
        return;
    }
    send(&mut writer, identity, ServerMessage::Ready, deadline)
        .await
        .unwrap();
    if matches!(end, AttachmentEnd::Idle) {
        return;
    }
    let operation_id = loop {
        match receive(&mut reader, identity, deadline).await.unwrap() {
            ClientMessage::Execute {
                operation_id,
                operation: Operation::Diagnostic,
                ..
            } => break operation_id,
            ClientMessage::Heartbeat => {}
            _ => panic!("unexpected worker frame"),
        }
    };
    if matches!(end, AttachmentEnd::BeforeAccepted) {
        return;
    }
    send(
        &mut writer,
        identity,
        ServerMessage::Accepted { operation_id },
        deadline,
    )
    .await
    .unwrap();
    let (outcome, valid_output) = match &end {
        AttachmentEnd::AfterResult
        | AttachmentEnd::HoldOpen { .. }
        | AttachmentEnd::BoxTools { .. } => (OperationOutcome::Exited { code: 0 }, true),
        AttachmentEnd::DiagnosticFailure(outcome) => (outcome.clone(), true),
        AttachmentEnd::InvalidDiagnosticOutput => (OperationOutcome::Exited { code: 0 }, false),
        AttachmentEnd::ShutdownDuringDiagnostic(stop) => {
            stop.cancel();
            return;
        }
        _ => return,
    };
    send_diagnostic_result(
        &mut writer,
        identity,
        deadline,
        operation_id,
        outcome,
        valid_output,
    )
    .await;
    if let AttachmentEnd::HoldOpen { ready, stop } = &end {
        ready.cancel();
        stop.cancelled().await;
    }
    if let AttachmentEnd::BoxTools { lose_after_send } = end {
        serve_box_tools(
            &mut reader,
            &mut writer,
            identity,
            deadline,
            lose_after_send,
        )
        .await;
    }
}

async fn send_diagnostic_result(
    writer: &mut FramedWrite<impl tokio::io::AsyncWrite + Unpin, FrameCodec<ServerMessage>>,
    identity: LeaseIdentity,
    deadline: Instant,
    operation_id: u64,
    outcome: OperationOutcome,
    valid_output: bool,
) {
    if valid_output {
        send(
            writer,
            identity,
            ServerMessage::Stdout {
                operation_id,
                sequence: 0,
                data: OutputChunk::new(DIAGNOSTIC_STDOUT.as_bytes().to_vec()).unwrap(),
            },
            deadline,
        )
        .await
        .unwrap();
        send(
            writer,
            identity,
            ServerMessage::Stderr {
                operation_id,
                sequence: 1,
                data: OutputChunk::new(DIAGNOSTIC_STDERR.as_bytes().to_vec()).unwrap(),
            },
            deadline,
        )
        .await
        .unwrap();
    }
    send(
        writer,
        identity,
        ServerMessage::Result {
            operation_id,
            sequence: if valid_output { 2 } else { 0 },
            outcome,
            truncated: false,
        },
        deadline,
    )
    .await
    .unwrap();
}

async fn serve_box_tools(
    reader: &mut FramedRead<impl tokio::io::AsyncRead + Unpin, FrameCodec<ClientMessage>>,
    writer: &mut FramedWrite<impl tokio::io::AsyncWrite + Unpin, FrameCodec<ServerMessage>>,
    identity: LeaseIdentity,
    deadline: Instant,
    lose_after_send: bool,
) {
    use patina_execution::box_tools::ToolResult;

    let kinds: &[&str] = if lose_after_send {
        &["write"]
    } else {
        &["read", "grep", "glob", "write", "edit"]
    };
    for &kind in kinds {
        let (id, operation) = loop {
            match receive(reader, identity, deadline).await.unwrap() {
                ClientMessage::Execute {
                    operation_id,
                    operation,
                    ..
                } => break (operation_id, operation),
                ClientMessage::Heartbeat => {}
                _ => panic!("unexpected workspace tool frame"),
            }
        };
        assert!(serde_json::to_value(&operation).unwrap()[kind].is_object());
        send(
            writer,
            identity,
            ServerMessage::Accepted { operation_id: id },
            deadline,
        )
        .await
        .unwrap();
        if lose_after_send {
            return;
        }
        let result = match operation {
            Operation::Read(_) => ToolResult::Read {
                revision: "fixture".to_owned(),
                lines: vec![],
                cursor: None,
                truncated: false,
            },
            Operation::Grep(_) => ToolResult::Grep {
                matches: vec![],
                cursor: None,
                truncated: false,
                scan_limited: false,
            },
            Operation::Glob(_) => ToolResult::Glob {
                paths: vec!["example.txt".to_owned()],
                cursor: None,
                truncated: false,
                scan_limited: false,
            },
            Operation::Write(_) => ToolResult::Write {
                revision: "fixture".to_owned().into(),
                size_bytes: 1,
                created: true,
            },
            Operation::Edit(_) => ToolResult::Edit {
                revision: "fixture".to_owned().into(),
                size_bytes: 2,
                replacements: 1,
            },
            Operation::Diagnostic
            | Operation::Bash(_)
            | Operation::DeliverResult { .. }
            | Operation::CacheResult { .. }
            | Operation::FetchResult { .. }
            | Operation::InstallSkillFile(_) => {
                panic!("expected file operation")
            }
        };
        let outcome = if matches!(kind, "write" | "edit") {
            OperationOutcome::Mutation { result }
        } else {
            OperationOutcome::ReadOnly { result }
        };
        send(
            writer,
            identity,
            ServerMessage::Result {
                operation_id: id,
                sequence: 0,
                outcome,
                truncated: false,
            },
            deadline,
        )
        .await
        .unwrap();
    }
}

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
            deadline_ms: Some(1_000),
            execution_deadline_at: None,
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
        let read_only = catalog(false).unwrap();
        let catalog = catalog(true).unwrap();
        assert!(read_only.get("write").is_none());
        assert!(read_only.get("edit").is_none());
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
