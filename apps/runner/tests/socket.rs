#![cfg(test)]

use std::{path::PathBuf, process::Stdio, time::Duration};

use patina_execution::{
    Bootstrap, Client, LeaseIdentity, LeaseToken, Limits, Operation, OperationOutcome,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, join},
    net::UnixListener,
    process::Command,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct FakeLauncher {
    socket: PathBuf,
    listener: UnixListener,
}

impl FakeLauncher {
    fn bind() -> Self {
        let socket = PathBuf::from(format!("/tmp/ar-{}.sock", Uuid::new_v4()));
        let listener = UnixListener::bind(&socket).unwrap();
        Self { socket, listener }
    }
}

impl Drop for FakeLauncher {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket);
    }
}

#[tokio::test]
async fn binary_bootstraps_outbound_and_runs_diagnostic_over_the_fake_attachment() {
    let launcher = FakeLauncher::bind();
    let lease = LeaseIdentity {
        launcher_incarnation: Uuid::new_v4(),
        lease_id: Uuid::new_v4(),
        application_id: Uuid::new_v4(),
        run_id: Uuid::new_v4(),
        fence: 4,
    };
    let limits = Limits {
        heartbeat: Duration::from_millis(50),
        stall: Duration::from_millis(400),
        ..Limits::default()
    };
    let mut runner = Command::new(env!("CARGO_BIN_EXE_patina-runner"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = runner.stdin.take().unwrap();
    let bootstrap = serde_json::to_vec(&serde_json::json!({
        "lease": lease,
        "socket": launcher.socket,
        "token": LeaseToken::new([3; 32]),
        "lease_ms": 5000,
        "limits": limits,
    }))
    .unwrap();
    stdin
        .write_u32(u32::try_from(bootstrap.len()).unwrap())
        .await
        .unwrap();
    stdin.write_all(&bootstrap).await.unwrap();
    drop(stdin);

    let (stream, _) = timeout(limits.handshake, launcher.listener.accept())
        .await
        .unwrap()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut worker = Client::attach(
        stream,
        lease,
        LeaseToken::new([3; 32]),
        deadline,
        limits,
        4096,
    )
    .await
    .unwrap();
    sleep(Duration::from_millis(600)).await;
    let output = worker
        .execute(Operation::Diagnostic, deadline, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(output.operation_id, 1);
    assert_eq!(output.outcome, OperationOutcome::Exited { code: 0 });
    assert_eq!(output.stdout, b"runner stdout\n");
    assert_eq!(output.stderr, b"runner stderr\n");
    assert!(!output.truncated);
    drop(worker);

    let output = timeout(Duration::from_secs(3), runner.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stdout.is_empty());
}

#[tokio::test]
async fn binary_bootstraps_and_runs_diagnostic_on_the_same_stdio_pipes() {
    stdio_diagnostic(false).await;
}

#[tokio::test]
async fn warm_runner_waits_beyond_the_handshake_before_accepting_bootstrap() {
    stdio_diagnostic(true).await;
}

async fn stdio_diagnostic(waiting: bool) {
    let lease = LeaseIdentity {
        launcher_incarnation: Uuid::new_v4(),
        lease_id: Uuid::new_v4(),
        application_id: Uuid::new_v4(),
        run_id: Uuid::new_v4(),
        fence: 4,
    };
    let limits = Limits::default();
    let mut command = Command::new(env!("CARGO_BIN_EXE_patina-runner"));
    if waiting {
        command.arg("--wait-for-lease");
    }
    let mut runner = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = runner.stdin.take().unwrap();
    let mut stdout = runner.stdout.take().unwrap();
    if waiting {
        assert_eq!(
            timeout(limits.handshake, stdout.read_u8())
                .await
                .unwrap()
                .unwrap(),
            1
        );
        assert!(
            timeout(
                limits.handshake + Duration::from_millis(100),
                stdout.read_u8()
            )
            .await
            .is_err()
        );
        stdin.write_u8(1).await.unwrap();
    }
    let token = LeaseToken::new([3; 32]);
    Bootstrap {
        socket: None,
        lease,
        token: token.clone(),
        lease_ms: 5000,
        limits,
    }
    .write(&mut stdin)
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut worker = Client::attach(join(stdout, stdin), lease, token, deadline, limits, 4096)
        .await
        .unwrap();
    let output = worker
        .execute(Operation::Diagnostic, deadline, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(output.outcome, OperationOutcome::Exited { code: 0 });
    assert_eq!(output.stdout, b"runner stdout\n");
    assert_eq!(output.stderr, b"runner stderr\n");
    drop(worker);
    let output = timeout(Duration::from_secs(3), runner.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
}

#[cfg(target_os = "linux")]
#[path = "socket/jobs.rs"]
mod jobs;
