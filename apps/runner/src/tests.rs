use std::{process::Stdio, time::Duration};

use patina_execution::{
    CancelReason, Client, ClientError, ClientMessage, FrameCodec, LeaseIdentity, LeaseToken,
    Limits, MAX_CAPTURE_BYTES, Operation, OperationOutcome, ServerMessage, WireError,
    deadline_within, receive, send,
};
use tokio::{
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    process::Command,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};
use tokio_util::{
    codec::{FramedRead, FramedWrite},
    sync::CancellationToken,
};
use uuid::Uuid;

use crate::{
    child,
    session::{self, RunnerError},
};

mod bash;
mod delivery;
mod jobs;

const LEASE: LeaseIdentity = LeaseIdentity {
    launcher_incarnation: Uuid::from_u128(1),
    lease_id: Uuid::from_u128(2),
    application_id: Uuid::from_u128(3),
    run_id: Uuid::from_u128(4),
    fence: 5,
};

const TOKEN: [u8; 32] = [7; 32];

fn limits() -> Limits {
    Limits {
        handshake: Duration::from_secs(2),
        heartbeat: Duration::from_millis(50),
        stall: Duration::from_secs(2),
        kill_grace: Duration::from_millis(30),
    }
}

struct FakeLauncher {
    socket: UnixStream,
    runner: JoinHandle<Result<(), RunnerError>>,
    deadline: Instant,
    limits: Limits,
    identity: LeaseIdentity,
}

impl FakeLauncher {
    fn launch(command: fn() -> Command, limits: Limits) -> Self {
        Self::launch_for(command, limits, Duration::from_secs(8))
    }

    fn launch_for(command: fn() -> Command, limits: Limits, lease: Duration) -> Self {
        let workspace = tempfile::tempdir().unwrap();
        Self::launch_with(command, limits, lease, workspace, None, None)
    }

    fn launch_with(
        command: fn() -> Command,
        limits: Limits,
        lease: Duration,
        workspace: tempfile::TempDir,
        results_parent: Option<std::path::PathBuf>,
        agent: Option<crate::workspace::Agent>,
    ) -> Self {
        let deadline = Instant::now() + lease;
        let identity = if results_parent.is_some() {
            LeaseIdentity {
                lease_id: uuid::Uuid::new_v4(),
                ..LEASE
            }
        } else {
            LEASE
        };
        let (socket, runner) = UnixStream::pair().unwrap();
        let runner = tokio::spawn(async move {
            session::serve(
                runner.into_split(),
                identity,
                &LeaseToken::new(TOKEN),
                deadline,
                deadline_within(deadline, limits.handshake),
                session::Options {
                    limits,
                    diagnostic: command,
                    workspace: workspace.path().to_owned(),
                    agent,
                    results_parent,
                },
            )
            .await
        });
        Self {
            socket,
            runner,
            deadline,
            limits,
            identity,
        }
    }

    async fn attach(self, output_budget: usize) -> (Client, JoinHandle<Result<(), RunnerError>>) {
        let worker = Client::attach(
            self.socket,
            self.identity,
            LeaseToken::new(TOKEN),
            self.deadline,
            self.limits,
            output_budget,
        )
        .await
        .unwrap();
        (worker, self.runner)
    }

    async fn raw(self) -> (RawWorker, JoinHandle<Result<(), RunnerError>>) {
        let (read, write) = self.socket.into_split();
        let mut worker = RawWorker {
            reader: FramedRead::new(read, FrameCodec::default()),
            writer: FramedWrite::new(write, FrameCodec::default()),
            deadline: self.deadline,
            identity: self.identity,
        };
        worker
            .send(ClientMessage::Hello {
                token: LeaseToken::new(TOKEN),
            })
            .await;
        assert!(matches!(worker.receive().await, ServerMessage::Ready));
        (worker, self.runner)
    }
}

#[tokio::test]
async fn read_only_operations_and_diagnostic_share_the_runner_session() {
    use patina_execution::box_tools::{ErrorCode, Glob, Grep, Read, ToolResult, WorkspacePath};

    let fake = FakeLauncher::launch(child::diagnostic, limits());
    let deadline = fake.deadline;
    let (mut worker, runner) = fake.attach(MAX_CAPTURE_BYTES).await;
    let cancel = CancellationToken::new();
    for (operation, result) in [
        (
            Operation::Read(Read {
                path: "missing.txt".to_owned().try_into().unwrap(),
                start_line: None,
                max_lines: None,
                cursor: None,
            }),
            ToolResult::Error {
                code: ErrorCode::NotFound,
            },
        ),
        (
            Operation::Grep(Grep {
                pattern: "needle".to_owned(),
                path: WorkspacePath::default(),
                include: None,
                literal: true,
                cursor: None,
            }),
            ToolResult::Grep {
                matches: vec![],
                cursor: None,
                truncated: false,
                scan_limited: false,
            },
        ),
        (
            Operation::Glob(Glob {
                pattern: "**".to_owned(),
                path: WorkspacePath::default(),
                cursor: None,
            }),
            ToolResult::Glob {
                paths: vec![],
                cursor: None,
                truncated: false,
                scan_limited: false,
            },
        ),
    ] {
        let output = worker.execute(operation, deadline, &cancel).await.unwrap();
        assert_eq!(output.outcome, OperationOutcome::ReadOnly { result });
        assert!(output.stdout.is_empty() && output.stderr.is_empty());
    }
    let output = worker.probe(deadline, &cancel).await.unwrap();
    assert_eq!(output.outcome, OperationOutcome::Exited { code: 0 });
    assert_eq!(
        output.stdout,
        patina_execution::DIAGNOSTIC_STDOUT.as_bytes()
    );
    assert_eq!(
        output.stderr,
        patina_execution::DIAGNOSTIC_STDERR.as_bytes()
    );
    drop(worker);
    assert!(matches!(
        runner.await.unwrap(),
        Err(RunnerError::Wire(WireError::Disconnected))
    ));
}

struct RawWorker {
    reader: FramedRead<OwnedReadHalf, FrameCodec<ServerMessage>>,
    writer: FramedWrite<OwnedWriteHalf, FrameCodec<ClientMessage>>,
    deadline: Instant,
    identity: LeaseIdentity,
}

impl RawWorker {
    async fn send(&mut self, message: ClientMessage) {
        send(&mut self.writer, self.identity, message, self.deadline)
            .await
            .unwrap();
    }

    async fn receive(&mut self) -> ServerMessage {
        loop {
            let message = receive(&mut self.reader, self.identity, self.deadline)
                .await
                .unwrap();
            if !matches!(message, ServerMessage::Heartbeat) {
                return message;
            }
        }
    }

    async fn execute(&mut self, id: u64) {
        self.send(ClientMessage::Execute {
            operation_id: id,
            operation: Operation::Diagnostic,
            timeout_ms: 7_000,
            max_output_bytes: MAX_CAPTURE_BYTES,
        })
        .await;
    }

    async fn child_pids(&mut self) -> Vec<u32> {
        assert!(matches!(
            self.receive().await,
            ServerMessage::Accepted { operation_id: 1 }
        ));
        let mut line = Vec::new();
        while !line.contains(&b'\n') {
            let ServerMessage::Stdout { data, .. } = self.receive().await else {
                panic!("expected fixture PIDs on stdout");
            };
            line.extend(data.into_bytes());
        }
        let pids: Vec<u32> =
            std::str::from_utf8(&line[..line.iter().position(|byte| *byte == b'\n').unwrap()])
                .unwrap()
                .split_whitespace()
                .map(|pid| pid.parse().unwrap())
                .collect();
        assert_eq!(pids.len(), 2);
        pids
    }
}

fn shell(script: &str) -> Command {
    let mut command = Command::new("/bin/sh");
    command.args(["-c", script]);
    command
}

fn quiet() -> Command {
    shell("trap '' TERM; /bin/sleep 60 & printf '%s %s\n' \"$$\" \"$!\"; wait")
}

fn flood() -> Command {
    shell(
        "trap '' TERM; /bin/sleep 60 & printf '%s %s\n' \"$$\" \"$!\"; /bin/dd if=/dev/zero bs=65536 count=64 2>/dev/null; wait",
    )
}

async fn assert_group_stopped(pids: &[u32]) {
    timeout(Duration::from_secs(2), async {
        for pid in pids {
            loop {
                let output = Command::new("/bin/ps")
                    .args(["-o", "stat=", "-p", &pid.to_string()])
                    .stderr(Stdio::null())
                    .output()
                    .await
                    .unwrap();
                if !output.status.success()
                    || String::from_utf8_lossy(&output.stdout)
                        .trim()
                        .starts_with('Z')
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .unwrap();
}

async fn heartbeat_until_revoked(
    worker: &mut RawWorker,
    mut runner: JoinHandle<Result<(), RunnerError>>,
) -> Result<(), RunnerError> {
    timeout(Duration::from_secs(2), async {
        loop {
            tokio::select! {
                result = &mut runner => break result.unwrap(),
                () = sleep(Duration::from_millis(30)) => {
                    if send(&mut worker.writer, LEASE, ClientMessage::Heartbeat, worker.deadline).await.is_err() {
                        break (&mut runner).await.unwrap();
                    }
                }
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn rejects_wrong_token_and_fence() {
    for (lease, token) in [
        (LEASE, LeaseToken::new([0; 32])),
        (LeaseIdentity { fence: 6, ..LEASE }, LeaseToken::new(TOKEN)),
    ] {
        let fake = FakeLauncher::launch(child::diagnostic, limits());
        let result = Client::attach(fake.socket, lease, token, fake.deadline, fake.limits, 0).await;
        assert!(matches!(
            result,
            Err(ClientError::BeforeOperation(WireError::Disconnected))
        ));
        assert!(matches!(
            fake.runner.await.unwrap(),
            Err(RunnerError::Wire(
                WireError::Authentication | WireError::Lease
            ))
        ));
    }
}

#[tokio::test]
async fn rejects_nonsequential_operation_id() {
    let (mut worker, runner) = FakeLauncher::launch(child::diagnostic, limits())
        .raw()
        .await;
    worker.execute(2).await;
    assert!(matches!(
        runner.await.unwrap(),
        Err(RunnerError::Wire(WireError::Sequence))
    ));
}

#[tokio::test]
async fn caps_combined_output_drains_the_child_and_accounts_for_the_run_budget() {
    fn finite_output() -> Command {
        shell("/bin/dd if=/dev/zero bs=65536 count=32 2>/dev/null; printf 'drained' >&2")
    }
    let (mut worker, runner) = FakeLauncher::launch(finite_output, limits())
        .attach(MAX_CAPTURE_BYTES + 7)
        .await;
    let cancel = CancellationToken::new();
    for expected in [MAX_CAPTURE_BYTES, 7, 0] {
        let output = worker
            .execute(
                Operation::Diagnostic,
                Instant::now() + Duration::from_secs(4),
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(output.outcome, OperationOutcome::Exited { code: 0 });
        assert!(output.truncated);
        assert_eq!(output.stdout.len() + output.stderr.len(), expected);
    }
    assert_eq!(worker.remaining_output_budget(), 0);
    drop(worker);
    assert!(matches!(
        runner.await.unwrap(),
        Err(RunnerError::Wire(WireError::Disconnected))
    ));
}

#[tokio::test]
async fn runner_enforces_operation_deadline_and_kills_the_group() {
    let (mut worker, runner) = FakeLauncher::launch(quiet, limits()).raw().await;
    worker
        .send(ClientMessage::Execute {
            operation_id: 1,
            operation: Operation::Diagnostic,
            timeout_ms: 300,
            max_output_bytes: MAX_CAPTURE_BYTES,
        })
        .await;
    let pids = worker.child_pids().await;
    assert!(matches!(
        worker.receive().await,
        ServerMessage::Result {
            outcome: OperationOutcome::TimedOut,
            ..
        }
    ));
    assert_group_stopped(&pids).await;
    drop(worker);
    assert!(matches!(
        runner.await.unwrap(),
        Err(RunnerError::Wire(WireError::Disconnected))
    ));
}

#[tokio::test]
async fn lease_watchdog_kills_the_group_despite_peer_heartbeats() {
    let timing = Limits {
        heartbeat: Duration::from_millis(30),
        stall: Duration::from_millis(200),
        ..limits()
    };
    let (mut worker, runner) = FakeLauncher::launch_for(quiet, timing, Duration::from_millis(500))
        .raw()
        .await;
    worker.execute(1).await;
    let pids = worker.child_pids().await;
    let result = heartbeat_until_revoked(&mut worker, runner).await;
    assert!(matches!(result, Err(RunnerError::Wire(WireError::Timeout))));
    assert_group_stopped(&pids).await;
}

#[tokio::test]
async fn cancel_kills_the_group_before_the_worker_drains_output() {
    let (mut worker, runner) = FakeLauncher::launch(flood, limits()).raw().await;
    worker.execute(1).await;
    let pids = worker.child_pids().await;
    sleep(Duration::from_millis(100)).await;
    worker
        .send(ClientMessage::Cancel {
            operation_id: 1,
            reason: CancelReason::Cancelled,
        })
        .await;
    assert_group_stopped(&pids).await;
    loop {
        if let ServerMessage::Result { outcome, .. } = worker.receive().await {
            assert_eq!(outcome, OperationOutcome::Cancelled);
            break;
        }
    }
    drop(worker);
    assert!(matches!(
        runner.await.unwrap(),
        Err(RunnerError::Wire(WireError::Disconnected))
    ));
}

#[tokio::test]
async fn stalled_output_revokes_the_lease_even_with_peer_heartbeats() {
    let timing = Limits {
        stall: Duration::from_millis(350),
        ..limits()
    };
    let (mut worker, runner) = FakeLauncher::launch(flood, timing).raw().await;
    worker.execute(1).await;
    let pids = worker.child_pids().await;
    let result = heartbeat_until_revoked(&mut worker, runner).await;
    assert!(matches!(result, Err(RunnerError::Wire(WireError::Timeout))));
    assert_group_stopped(&pids).await;
}

#[tokio::test]
async fn disconnect_mid_operation_terminates_and_reaps_the_group() {
    let (mut worker, runner) = FakeLauncher::launch(quiet, limits()).raw().await;
    worker.execute(1).await;
    let pids = worker.child_pids().await;
    drop(worker);
    assert!(matches!(
        runner.await.unwrap(),
        Err(RunnerError::Wire(WireError::Disconnected))
    ));
    assert_group_stopped(&pids).await;
}
