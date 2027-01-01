#![cfg(test)]

use std::time::Duration;

use patina_execution::box_tools::{
    BASH_PREVIEW_BYTES, Bash, BashStatus, BashStream, Edit, Glob, Grep, LineEnding, PAGE_BYTES,
    Read, ReadLine, ToolResult, WorkspacePath, Write,
};
use patina_execution::{
    CancelReason, Client, ClientError, ClientMessage, Frame, FrameCodec, LeaseIdentity, LeaseToken,
    Limits, MAX_CHUNK_BYTES, MAX_FRAME_BYTES, Operation, OperationOutcome, OutputChunk,
    ServerMessage, WireError, receive, send,
};
use tokio::{
    net::UnixStream,
    time::{Instant, sleep, timeout, timeout_at},
};
use tokio_util::{
    bytes::BytesMut,
    codec::{Decoder, Encoder, FramedRead, FramedWrite},
    sync::CancellationToken,
};
use uuid::Uuid;

const LEASE: LeaseIdentity = LeaseIdentity {
    launcher_incarnation: Uuid::from_u128(1),
    lease_id: Uuid::from_u128(2),
    application_id: Uuid::from_u128(3),
    run_id: Uuid::from_u128(4),
    fence: 17,
};

const ENVELOPE: &str = concat!(
    r#"{"version":6,"lease":{"launcher_incarnation":"00000000-0000-0000-0000-000000000001","#,
    r#""lease_id":"00000000-0000-0000-0000-000000000002","#,
    r#""application_id":"00000000-0000-0000-0000-000000000003","#,
    r#""run_id":"00000000-0000-0000-0000-000000000004","fence":17},"message":"#,
);

fn framed(payload: &str) -> BytesMut {
    let mut bytes = BytesMut::from(
        u32::try_from(payload.len())
            .unwrap()
            .to_be_bytes()
            .as_slice(),
    );
    bytes.extend_from_slice(payload.as_bytes());
    bytes
}

#[test]
fn gateway_delivery_frames_round_trip_on_version_six() {
    let messages = [
        ClientMessage::Execute {
            operation_id: 1,
            operation: Operation::DeliverResult {
                size_bytes: MAX_CHUNK_BYTES,
                sha256: [3; 32],
            },
            timeout_ms: 500,
            max_output_bytes: 0,
        },
        ClientMessage::ResultChunk {
            operation_id: 1,
            offset: 0,
            data: OutputChunk::new(vec![255; MAX_CHUNK_BYTES]).unwrap(),
        },
        ClientMessage::ResultEnd { operation_id: 1 },
    ];
    for message in messages {
        round_trip(Frame::new(LEASE, message));
    }
    round_trip(Frame::new(
        LEASE,
        ServerMessage::Result {
            operation_id: 1,
            sequence: 0,
            outcome: OperationOutcome::ResultDelivered,
            truncated: false,
        },
    ));
}

#[test]
fn mutation_frames_round_trip_on_version_six() {
    let path = "src/file".to_owned().try_into().unwrap();
    let output = "new".to_owned();
    let revision = "opaque".to_owned();
    for operation in [
        Operation::Write(Write {
            path: WorkspacePath::default(),
            text: String::new(),
            expected_revision: None,
        }),
        Operation::Write(Write {
            path,
            text: output.clone(),
            expected_revision: Some(revision.clone().into()),
        }),
        Operation::Edit(Edit {
            path: WorkspacePath::default(),
            old_string: "old\r\n".to_owned(),
            new_string: output,
            expected_revision: revision.clone().into(),
            replace_all: true,
        }),
        Operation::Bash(Bash {
            command: "printf output".to_owned(),
            cwd: WorkspacePath::default(),
            timeout_ms: Some(900),
        }),
    ] {
        round_trip(Frame::new(
            LEASE,
            ClientMessage::Execute {
                operation_id: 1,
                operation,
                timeout_ms: 5000,
                max_output_bytes: 512,
            },
        ));
    }
    for result in [
        ToolResult::Write {
            revision: revision.clone().into(),
            size_bytes: 3,
            created: false,
        },
        ToolResult::Edit {
            revision: revision.into(),
            size_bytes: 3,
            replacements: 1,
        },
        ToolResult::Bash {
            promotion_error: None,
            status: BashStatus::Exited,
            exit_code: Some(0),
            signal: None,
            duration_ms: 24,
            stdout: BashStream {
                preview: "output".to_owned(),
                observed_bytes: 6,
                stored_bytes: 6,
                saved_path: None,
                capture_complete: true,
                preview_truncated: false,
            },
            stderr: BashStream {
                capture_complete: true,
                ..BashStream::default()
            },
        },
        ToolResult::Error {
            code: patina_execution::box_tools::ErrorCode::StaleRevision,
        },
    ] {
        round_trip(Frame::new(
            LEASE,
            ServerMessage::Result {
                operation_id: 1,
                sequence: 0,
                truncated: false,
                outcome: OperationOutcome::Mutation { result },
            },
        ));
    }
    let edit_without_revision =
        serde_json::json!({"path": "file", "old_string": "old", "new_string": "new"});
    assert!(serde_json::from_value::<Edit>(edit_without_revision).is_err());
}

fn round_trip<T>(frame: Frame<T>)
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    let mut codec = FrameCodec::<T>::default();
    let mut bytes = BytesMut::new();
    let expected = serde_json::to_value(&frame).unwrap();
    assert_eq!(expected["version"], 6);
    codec.encode(frame, &mut bytes).unwrap();
    let decoded = codec.decode(&mut bytes).unwrap().unwrap();
    assert_eq!(expected, serde_json::to_value(decoded).unwrap());
    assert!(bytes.is_empty());
}

#[test]
fn read_only_frames_round_trip_and_reject_malformed_paths() {
    let requests = [
        Operation::Read(Read {
            path: "src/file".to_owned().try_into().unwrap(),
            start_line: Some(1),
            max_lines: Some(2),
            cursor: None,
        }),
        Operation::Grep(Grep {
            pattern: "needle".to_owned(),
            path: WorkspacePath::default(),
            include: Some("*.rs".to_owned()),
            literal: true,
            cursor: None,
        }),
        Operation::Glob(Glob {
            pattern: "**/*.rs".to_owned(),
            path: WorkspacePath::default(),
            cursor: None,
        }),
    ];
    for operation in requests {
        let mut codec = FrameCodec::<ClientMessage>::default();
        let mut bytes = BytesMut::new();
        let message = ClientMessage::Execute {
            operation_id: 1,
            operation,
            timeout_ms: 5000,
            max_output_bytes: 32768,
        };
        let frame = Frame::new(LEASE, message);
        let expected = serde_json::to_value(&frame).unwrap();
        codec.encode(frame, &mut bytes).unwrap();
        let decoded = codec.decode(&mut bytes).unwrap().unwrap();
        assert_eq!(expected, serde_json::to_value(decoded).unwrap());
        assert!(bytes.is_empty());
    }
    let message = ServerMessage::Result {
        operation_id: 1,
        sequence: 0,
        truncated: false,
        outcome: OperationOutcome::ReadOnly {
            result: ToolResult::Read {
                revision: "rev".to_owned(),
                lines: vec![ReadLine {
                    line: 1,
                    byte_offset: 0,
                    text: "é".to_owned(),
                    ending: LineEnding::CrLf,
                    truncated: false,
                }],
                cursor: None,
                truncated: false,
            },
        },
    };
    let mut codec = FrameCodec::<ServerMessage>::default();
    let mut bytes = BytesMut::new();
    let frame = Frame::new(LEASE, message);
    let expected = serde_json::to_value(&frame).unwrap();
    codec.encode(frame, &mut bytes).unwrap();
    let decoded = codec.decode(&mut bytes).unwrap().unwrap();
    assert_eq!(expected, serde_json::to_value(decoded).unwrap());

    let invalid = Frame::new(
        LEASE,
        ClientMessage::Execute {
            operation_id: 1,
            operation: Operation::Read(
                serde_json::from_value(serde_json::json!({"path": "file"})).unwrap(),
            ),
            timeout_ms: 1,
            max_output_bytes: 1,
        },
    );
    let json = serde_json::to_string(&invalid).unwrap();
    let mut codec = FrameCodec::<ClientMessage>::default();
    assert!(matches!(
        codec.decode(&mut framed(
            &json.replace(r#""path":"file""#, r#""path":"../file""#)
        )),
        Err(WireError::Json)
    ));
    assert!(matches!(
        codec.decode(&mut framed(
            &json.replace(r#""version":6"#, r#""version":5"#)
        )),
        Err(WireError::Version)
    ));
}

#[test]
fn hello_and_binary_output_match_golden_frames() {
    let mut bytes = BytesMut::new();
    FrameCodec::default()
        .encode(
            Frame::new(
                LEASE,
                ClientMessage::Hello {
                    token: LeaseToken::new([0; 32]),
                },
            ),
            &mut bytes,
        )
        .unwrap();
    assert_eq!(
        bytes,
        framed(&format!(
            r#"{ENVELOPE}{{"type":"hello","token":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}}}"#
        ))
    );

    bytes.clear();
    FrameCodec::default()
        .encode(
            Frame::new(
                LEASE,
                ServerMessage::Stderr {
                    operation_id: 1,
                    sequence: 0,
                    data: OutputChunk::new(vec![0, 255, 128]).unwrap(),
                },
            ),
            &mut bytes,
        )
        .unwrap();
    assert_eq!(
        bytes,
        framed(&format!(
            r#"{ENVELOPE}{{"type":"stderr","operation_id":1,"sequence":0,"data":"AP+A"}}}}"#
        ))
    );
}

#[test]
fn incomplete_frames_are_retained_until_eof() {
    let mut codec = FrameCodec::<ClientMessage>::default();
    for input in [&[0, 0, 0][..], &[0, 0, 0, 5], &[0, 0, 0, 5, b'{']] {
        let mut bytes = BytesMut::from(input);
        assert!(codec.decode(&mut bytes).unwrap().is_none());
        assert_eq!(bytes.as_ref(), input);
        assert!(matches!(
            codec.decode_eof(&mut bytes),
            Err(WireError::IncompleteFrame)
        ));
    }
}

#[test]
fn rejects_zero_and_oversized_lengths_from_the_header() {
    let mut codec = FrameCodec::<ClientMessage>::default();
    let mut zero = BytesMut::from(&[0; 4][..]);
    assert!(matches!(
        codec.decode(&mut zero),
        Err(WireError::EmptyFrame)
    ));
    for length in [u32::try_from(MAX_FRAME_BYTES + 1).unwrap(), u32::MAX] {
        let mut bytes = BytesMut::from(length.to_be_bytes().as_slice());
        assert!(matches!(
            codec.decode(&mut bytes),
            Err(WireError::FrameSize)
        ));
    }
}

#[test]
fn rejects_invalid_json_version_and_chunks() {
    let mut codec = FrameCodec::<ClientMessage>::default();
    assert!(matches!(
        codec.decode(&mut framed("{")),
        Err(WireError::Json)
    ));
    let heartbeat = format!(r#"{ENVELOPE}{{"type":"heartbeat"}}}}"#);
    let mut bytes = framed(&heartbeat.replacen(r#""version":6"#, r#""version":5"#, 1));
    assert!(matches!(codec.decode(&mut bytes), Err(WireError::Version)));
    assert!(matches!(
        OutputChunk::new(vec![0; MAX_CHUNK_BYTES + 1]),
        Err(WireError::ChunkSize)
    ));
}

struct FakePeer {
    reader: FramedRead<tokio::net::unix::OwnedReadHalf, FrameCodec<ClientMessage>>,
    writer: FramedWrite<tokio::net::unix::OwnedWriteHalf, FrameCodec<ServerMessage>>,
    deadline: Instant,
}

impl FakePeer {
    async fn new(stream: UnixStream, deadline: Instant) -> Self {
        let (read, write) = stream.into_split();
        let mut peer = Self {
            reader: FramedRead::new(read, FrameCodec::default()),
            writer: FramedWrite::new(write, FrameCodec::default()),
            deadline,
        };
        assert!(matches!(
            peer.receive().await.unwrap(),
            ClientMessage::Hello { .. }
        ));
        peer.send(ServerMessage::Ready).await;
        peer
    }

    async fn receive(&mut self) -> Result<ClientMessage, WireError> {
        receive(&mut self.reader, LEASE, self.deadline).await
    }

    async fn send(&mut self, message: ServerMessage) {
        send(&mut self.writer, LEASE, message, self.deadline)
            .await
            .unwrap();
    }
}

async fn client(stream: UnixStream, deadline: Instant) -> Client {
    Client::attach(
        stream,
        LEASE,
        LeaseToken::new([0; 32]),
        deadline,
        Limits::default(),
        4096,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn bad_output_sequence_revokes_lease() {
    let (worker, runner) = UnixStream::pair().unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let task = tokio::spawn(async move {
        let mut peer = FakePeer::new(runner, deadline).await;
        assert!(matches!(
            peer.receive().await.unwrap(),
            ClientMessage::Execute {
                operation_id: 1,
                ..
            }
        ));
        peer.send(ServerMessage::Accepted { operation_id: 1 }).await;
        peer.send(ServerMessage::Stderr {
            operation_id: 1,
            sequence: 1,
            data: OutputChunk::new(vec![42]).unwrap(),
        })
        .await;
        assert!(matches!(peer.receive().await, Err(WireError::Disconnected)));
    });
    let mut worker = client(worker, deadline).await;
    let result = worker
        .execute(Operation::Diagnostic, deadline, &CancellationToken::new())
        .await;
    assert!(matches!(
        result,
        Err(ClientError::UnknownOutcome {
            operation_id: 1,
            source: WireError::Sequence
        })
    ));
    task.await.unwrap();
}

#[tokio::test]
async fn oversized_bash_preview_revokes_the_lease() {
    let (worker, runner) = UnixStream::pair().unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let task = tokio::spawn(async move {
        let mut peer = FakePeer::new(runner, deadline).await;
        assert!(matches!(
            peer.receive().await.unwrap(),
            ClientMessage::Execute {
                operation_id: 1,
                operation: Operation::Bash(_),
                ..
            }
        ));
        peer.send(ServerMessage::Accepted { operation_id: 1 }).await;
        let stream = |size: usize| BashStream {
            preview: "a".repeat(size),
            preview_truncated: false,
            capture_complete: true,
            observed_bytes: size as u64,
            stored_bytes: size,
            saved_path: None,
        };
        peer.send(ServerMessage::Result {
            operation_id: 1,
            sequence: 0,
            truncated: false,
            outcome: OperationOutcome::Mutation {
                result: ToolResult::Bash {
                    promotion_error: None,
                    status: BashStatus::Exited,
                    exit_code: Some(0),
                    signal: None,
                    duration_ms: 5,
                    stdout: stream(BASH_PREVIEW_BYTES / 2),
                    stderr: stream(BASH_PREVIEW_BYTES / 2 + 1),
                },
            },
        })
        .await;
        assert!(matches!(peer.receive().await, Err(WireError::Disconnected)));
    });
    let mut worker = Client::attach(
        worker,
        LEASE,
        LeaseToken::new([0; 32]),
        deadline,
        Limits::default(),
        PAGE_BYTES,
    )
    .await
    .unwrap();
    let result = worker
        .execute(
            Operation::Bash(Bash {
                command: "true".to_owned(),
                cwd: WorkspacePath::default(),
                timeout_ms: None,
            }),
            deadline,
            &CancellationToken::new(),
        )
        .await;
    assert!(matches!(
        result,
        Err(ClientError::UnknownOutcome {
            operation_id: 1,
            source: WireError::OutputBudget
        })
    ));
    task.await.unwrap();
}

#[tokio::test]
async fn idle_loss_only_counts_completed_run_operations() {
    for run_operation in [false, true] {
        let (worker, runner) = UnixStream::pair().unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        let task = tokio::spawn(async move {
            let mut peer = FakePeer::new(runner, deadline).await;
            for expected_id in 1..=1 + u64::from(run_operation) {
                assert!(matches!(
                    peer.receive().await.unwrap(),
                    ClientMessage::Execute {
                        operation_id,
                        operation: Operation::Diagnostic,
                        ..
                    } if operation_id == expected_id
                ));
                peer.send(ServerMessage::Accepted {
                    operation_id: expected_id,
                })
                .await;
                peer.send(ServerMessage::Stdout {
                    operation_id: expected_id,
                    sequence: 0,
                    data: OutputChunk::new(vec![42]).unwrap(),
                })
                .await;
                peer.send(ServerMessage::Result {
                    operation_id: expected_id,
                    sequence: 1,
                    outcome: OperationOutcome::Exited { code: 0 },
                    truncated: false,
                })
                .await;
            }
        });
        let mut worker = client(worker, deadline).await;
        let cancel = CancellationToken::new();
        let output = worker.probe(deadline, &cancel).await.unwrap();
        assert_eq!(output.operation_id, 1);
        assert_eq!(output.stdout, [42]);
        assert_eq!(worker.remaining_output_budget(), 4095);
        if run_operation {
            let output = worker
                .execute(Operation::Diagnostic, deadline, &cancel)
                .await
                .unwrap();
            assert_eq!(output.operation_id, 2);
        }
        let loss = timeout_at(deadline, worker.wait_for_loss()).await.unwrap();
        assert!(matches!(
            (run_operation, loss),
            (false, ClientError::BeforeOperation(WireError::Disconnected))
                | (true, ClientError::AfterOperation(WireError::Disconnected))
        ));
        task.await.unwrap();
    }
}

#[tokio::test]
async fn disconnect_during_execute_or_probe_is_unknown_even_if_ack_is_lost() {
    for (probe, acknowledge) in [(false, false), (false, true), (true, false), (true, true)] {
        let (worker, runner) = UnixStream::pair().unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        let task = tokio::spawn(async move {
            let mut peer = FakePeer::new(runner, deadline).await;
            assert!(matches!(
                peer.receive().await.unwrap(),
                ClientMessage::Execute {
                    operation_id: 1,
                    ..
                }
            ));
            if acknowledge {
                peer.send(ServerMessage::Accepted { operation_id: 1 }).await;
                peer.send(ServerMessage::Stdout {
                    operation_id: 1,
                    sequence: 0,
                    data: OutputChunk::new(vec![42]).unwrap(),
                })
                .await;
            }
        });
        let mut worker = client(worker, deadline).await;
        let cancel = CancellationToken::new();
        let first = if probe {
            worker.probe(deadline, &cancel).await
        } else {
            worker
                .execute(Operation::Diagnostic, deadline, &cancel)
                .await
        };
        let after_loss = worker
            .execute(Operation::Diagnostic, deadline, &cancel)
            .await;
        for result in [first, after_loss] {
            assert!(matches!(
                result,
                Err(ClientError::UnknownOutcome {
                    operation_id: 1,
                    source: WireError::Disconnected
                })
            ));
        }
        task.await.unwrap();
    }
}

#[tokio::test]
async fn cancel_is_bounded_even_when_the_peer_keeps_sending_heartbeats() {
    let (worker, runner) = UnixStream::pair().unwrap();
    let deadline = Instant::now() + Duration::from_secs(4);
    let limits = Limits {
        heartbeat: Duration::from_millis(30),
        stall: Duration::from_millis(220),
        kill_grace: Duration::from_millis(20),
        ..Limits::default()
    };
    let cancel = CancellationToken::new();
    let cancel_operation = cancel.clone();
    let task = tokio::spawn(async move {
        let mut peer = FakePeer::new(runner, deadline).await;
        assert!(matches!(
            peer.receive().await.unwrap(),
            ClientMessage::Execute {
                operation_id: 1,
                ..
            }
        ));
        peer.send(ServerMessage::Accepted { operation_id: 1 }).await;
        cancel_operation.cancel();
        let mut received_cancel = false;
        loop {
            tokio::select! {
                message = peer.receive() => match message {
                    Err(WireError::Disconnected) => break,
                    Ok(ClientMessage::Cancel { operation_id: 1, reason: CancelReason::Cancelled }) => {
                        received_cancel = true;
                    }
                    Ok(ClientMessage::Heartbeat) => {
                        // If heartbeats keep arriving, the client's silence timer cannot end the call.
                        let message = send(&mut peer.writer, LEASE, ServerMessage::Heartbeat, deadline).await;
                        if message.is_err() {
                            break;
                        }
                    }
                    _ => panic!("unexpected client message"),
                },
                () = sleep(Duration::from_secs(1)) => panic!("worker stopped sending heartbeats"),
            }
        }
        assert!(received_cancel);
    });
    let mut worker = Client::attach(worker, LEASE, LeaseToken::new([0; 32]), deadline, limits, 0)
        .await
        .unwrap();
    let result = timeout(
        Duration::from_secs(1),
        worker.execute(Operation::Diagnostic, deadline, &cancel),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(ClientError::UnknownOutcome {
            operation_id: 1,
            source: WireError::Timeout
        })
    ));
    task.await.unwrap();
}
