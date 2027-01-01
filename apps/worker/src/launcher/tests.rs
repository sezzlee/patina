use std::{fs, time::Duration};

use patina_contracts::{ApplicationId, RunId};
use patina_execution::{
    ClientMessage, DIAGNOSTIC_STDERR, DIAGNOSTIC_STDOUT, FrameCodec, LeaseIdentity, LeaseToken,
    Operation, OperationOutcome, OutputChunk, ServerMessage, receive, send,
};
use patina_store::{
    box_capacity::{BoxBudget, BoxCandidate},
    execution::RunFence,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
};
use tokio_util::{
    codec::{FramedRead, FramedWrite},
    sync::CancellationToken,
};

use super::*;

mod attachment;
mod heartbeat;
mod workspace;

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
            | Operation::BashOrJob { .. }
            | Operation::Job(_)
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
