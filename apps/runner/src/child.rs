use std::{
    os::unix::process::ExitStatusExt,
    process::{ExitStatus, Stdio},
};

use patina_execution::{
    CancelReason, DIAGNOSTIC_STDERR, DIAGNOSTIC_STDOUT, Limits, MAX_CHUNK_BYTES, OperationId,
    OperationOutcome, OutputChunk, ServerMessage, deadline_within,
};
use rustix::{
    io::Errno,
    process::{Pid, Signal, kill_process_group, test_kill_process_group},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, Command},
    sync::{mpsc, oneshot},
    time::{Duration, Instant, sleep, sleep_until, timeout, timeout_at},
};
use tokio_util::sync::CancellationToken;

use crate::session::{RunnerError, enqueue};

pub(crate) const PROCESS_POLL_INTERVAL: Duration = Duration::from_millis(5);

pub(crate) fn diagnostic() -> Command {
    let mut command = Command::new("/bin/sh");
    command.args([
        "-c",
        "printf '%s' \"$1\"; printf '%s' \"$2\" >&2",
        "diagnostic",
        DIAGNOSTIC_STDOUT,
        DIAGNOSTIC_STDERR,
    ]);
    command
}

#[derive(Clone, Copy)]
pub(crate) struct Call {
    pub(crate) operation_id: OperationId,
    pub(crate) deadline: Instant,
    pub(crate) lease_deadline: Instant,
    pub(crate) max_output_bytes: usize,
    pub(crate) limits: Limits,
}

pub(crate) fn spawn(mut command: Command, environment: &[(&str, &str)]) -> std::io::Result<Child> {
    command
        .env_clear()
        .envs(environment.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
}

pub(crate) fn group(child: &Child) -> Result<Pid, RunnerError> {
    child
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(Pid::from_raw)
        .ok_or(RunnerError::Cleanup)
}

pub(crate) async fn run(
    command: Command,
    outgoing: &mpsc::Sender<ServerMessage>,
    call: Call,
    mut stopped: oneshot::Receiver<CancelReason>,
    abandoned: &CancellationToken,
) -> Result<(), RunnerError> {
    let operation_id = call.operation_id;
    let write_deadline = deadline_within(call.lease_deadline, call.limits.stall);
    tokio::select! {
        biased;
        () = abandoned.cancelled() => return Ok(()),
        result = enqueue(outgoing, ServerMessage::Accepted { operation_id }, write_deadline) => result?,
    }

    let mut capture = Capture {
        remaining: call.max_output_bytes,
        sequence: 0,
        truncated: false,
    };
    let outcome = if let Ok(reason) = stopped.try_recv() {
        stopped_outcome(reason)
    } else if Instant::now() >= call.deadline {
        OperationOutcome::TimedOut
    } else {
        match spawn(command, &[]) {
            Ok(mut child) => {
                let group = group(&child)?;
                match supervise(
                    &mut child,
                    &mut capture,
                    outgoing,
                    call,
                    &mut stopped,
                    abandoned,
                )
                .await
                {
                    Ok(Completion::Exited(status)) => exit_outcome(status)?,
                    Ok(Completion::Stopped(reason)) => {
                        terminate(&mut child, group, call, call.lease_deadline).await?;
                        stopped_outcome(reason)
                    }
                    Err(error) => {
                        terminate(&mut child, group, call, call.lease_deadline).await?;
                        return Err(error);
                    }
                }
            }
            Err(_) => OperationOutcome::StartFailed,
        }
    };

    tokio::select! {
        biased;
        () = abandoned.cancelled() => Ok(()),
        result = enqueue(
            outgoing,
            ServerMessage::Result {
                operation_id,
                sequence: capture.sequence,
                outcome,
                truncated: capture.truncated,
            },
            deadline_within(call.lease_deadline, call.limits.stall),
        ) => Ok(result?),
    }
}

enum Completion {
    Exited(ExitStatus),
    Stopped(CancelReason),
}

async fn supervise(
    child: &mut Child,
    capture: &mut Capture,
    outgoing: &mpsc::Sender<ServerMessage>,
    call: Call,
    stopped: &mut oneshot::Receiver<CancelReason>,
    abandoned: &CancellationToken,
) -> Result<Completion, RunnerError> {
    let stdout = child.stdout.take().ok_or(RunnerError::Cleanup)?;
    let stderr = child.stderr.take().ok_or(RunnerError::Cleanup)?;
    tokio::select! {
        biased;
        () = abandoned.cancelled() => Ok(Completion::Stopped(CancelReason::Cancelled)),
        reason = stopped => Ok(Completion::Stopped(reason.unwrap_or(CancelReason::Cancelled))),
        () = sleep_until(call.deadline) => Ok(Completion::Stopped(CancelReason::Deadline)),
        status = async {
            capture.forward(stdout, stderr, outgoing, call).await?;
            Ok::<_, RunnerError>(child.wait().await?)
        } => status.map(Completion::Exited),
    }
}

struct Capture {
    remaining: usize,
    sequence: u64,
    truncated: bool,
}

impl Capture {
    async fn forward(
        &mut self,
        mut stdout: impl AsyncRead + Unpin,
        mut stderr: impl AsyncRead + Unpin,
        outgoing: &mpsc::Sender<ServerMessage>,
        call: Call,
    ) -> Result<(), RunnerError> {
        let mut stdout_buffer = vec![0; MAX_CHUNK_BYTES];
        let mut stderr_buffer = vec![0; MAX_CHUNK_BYTES];
        let mut stdout_open = true;
        let mut stderr_open = true;
        while stdout_open || stderr_open {
            let (bytes, is_stdout) = tokio::select! {
                size = stdout.read(&mut stdout_buffer), if stdout_open => {
                    let size = size?;
                    stdout_open = size != 0;
                    (&stdout_buffer[..size], true)
                }
                size = stderr.read(&mut stderr_buffer), if stderr_open => {
                    let size = size?;
                    stderr_open = size != 0;
                    (&stderr_buffer[..size], false)
                }
            };
            let capture = bytes.len().min(self.remaining);
            if capture == 0 {
                self.truncated |= !bytes.is_empty();
                continue;
            }
            let data = OutputChunk::new(bytes[..capture].to_vec())?;
            let operation_id = call.operation_id;
            let sequence = self.sequence;
            let message = if is_stdout {
                ServerMessage::Stdout {
                    operation_id,
                    sequence,
                    data,
                }
            } else {
                ServerMessage::Stderr {
                    operation_id,
                    sequence,
                    data,
                }
            };
            enqueue(
                outgoing,
                message,
                deadline_within(call.lease_deadline, call.limits.stall),
            )
            .await?;
            self.remaining -= capture;
            self.sequence += 1;
            self.truncated |= capture < bytes.len();
        }
        Ok(())
    }
}

pub(crate) fn stopped_outcome(reason: CancelReason) -> OperationOutcome {
    match reason {
        CancelReason::Cancelled => OperationOutcome::Cancelled,
        CancelReason::Deadline => OperationOutcome::TimedOut,
    }
}

pub(crate) fn exit_outcome(status: ExitStatus) -> Result<OperationOutcome, RunnerError> {
    if let Some(code) = status.code() {
        return Ok(OperationOutcome::Exited { code });
    }
    status
        .signal()
        .map(|signal| OperationOutcome::Signalled { signal })
        .ok_or(RunnerError::Cleanup)
}

pub(crate) async fn terminate(
    child: &mut Child,
    group: Pid,
    call: Call,
    grace_end: Instant,
) -> Result<ExitStatus, RunnerError> {
    // Keep the leader unreaped until the final group signal so its ID cannot be recycled.
    if kill_process_group(group, Signal::TERM).is_ok() {
        let grace_deadline = deadline_within(grace_end, call.limits.kill_grace);
        if grace_deadline > Instant::now() {
            sleep_until(grace_deadline).await;
        }
    }
    let killed = matches!(
        kill_process_group(group, Signal::KILL),
        Ok(()) | Err(Errno::SRCH)
    );
    if !killed {
        let _ = child.start_kill();
    }
    let Ok(Ok(status)) = timeout(call.limits.stall, child.wait()).await else {
        return Err(RunnerError::Cleanup);
    };
    if !killed {
        // Darwin can return EPERM while the process group contains only zombies.
        timeout_at(
            deadline_within(call.lease_deadline, call.limits.stall),
            wait_group_absent(group),
        )
        .await
        .map_err(|_| RunnerError::Cleanup)??;
    }
    Ok(status)
}

pub(crate) async fn wait_group_absent(group: Pid) -> Result<(), RunnerError> {
    loop {
        match test_kill_process_group(group) {
            Err(Errno::SRCH) => return Ok(()),
            Ok(()) | Err(Errno::INTR | Errno::PERM) => sleep(PROCESS_POLL_INTERVAL).await,
            Err(_) => return Err(RunnerError::Cleanup),
        }
    }
}
