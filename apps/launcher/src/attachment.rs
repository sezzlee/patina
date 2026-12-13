use std::io;

use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use patina_execution::{Bootstrap, BootstrapError, Limits, MAX_FRAME_BYTES, deadline_within};
use thiserror::Error;
use tokio::{
    io::{
        self as tokio_io, AsyncBufRead, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
        BufReader,
    },
    time::{Instant, error::Elapsed, timeout_at},
};

use crate::{
    backend::{Backend, BackendError, RunnerIo},
    lease::CreatedLease,
};

const RELAY_BUFFER_BYTES: usize = 8192;

#[derive(Debug, Error)]
enum RelayError {
    #[error(transparent)]
    Upgrade(#[from] hyper::Error),
    #[error(transparent)]
    Backend(#[from] BackendError),
    #[error(transparent)]
    Bootstrap(#[from] BootstrapError),
    #[error(transparent)]
    Timeout(#[from] Elapsed),
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub(crate) async fn serve(
    backend: &dyn Backend,
    name: &str,
    created: &CreatedLease,
    hard_deadline: Instant,
    upgrade: OnUpgrade,
) -> &'static str {
    match attach(backend, name, created, hard_deadline, upgrade).await {
        Ok(()) => "attachment_closed",
        Err(RelayError::Timeout(_)) => "attachment_timeout",
        Err(_) => "attachment_failed",
    }
}

async fn attach(
    backend: &dyn Backend,
    name: &str,
    created: &CreatedLease,
    hard_deadline: Instant,
    upgrade: OnUpgrade,
) -> Result<(), RelayError> {
    let limits = Limits::default();
    let deadline = deadline_within(hard_deadline, limits.handshake);
    let (worker, runner) = timeout_at(deadline, async {
        let worker = TokioIo::new(upgrade.await?);
        let mut runner = backend.attach(name).await?;
        let lease_ms = hard_deadline
            .saturating_duration_since(Instant::now())
            .as_millis();
        Bootstrap {
            socket: None,
            lease: created.identity,
            token: created.execution_token.clone(),
            lease_ms: u64::try_from(lease_ms).unwrap_or(u64::MAX),
            limits,
        }
        .write(&mut runner.stdin)
        .await?;
        Ok::<_, RelayError>((worker, runner))
    })
    .await??;
    relay(worker, runner, deadline).await
}

async fn relay(
    worker: impl AsyncRead + AsyncWrite + Unpin,
    RunnerIo { mut stdin, stdout }: RunnerIo,
    deadline: Instant,
) -> Result<(), RelayError> {
    let (read, mut write) = tokio_io::split(worker);
    let mut from_worker = BufReader::with_capacity(RELAY_BUFFER_BYTES, read);
    let mut from_runner = BufReader::with_capacity(RELAY_BUFFER_BYTES, stdout);
    tokio::select! {
        result = tokio_io::copy_buf(&mut from_worker, &mut stdin) => { result?; }
        result = async {
            timeout_at(deadline, forward_first_frame(&mut from_runner, &mut write)).await??;
            tokio_io::copy_buf(&mut from_runner, &mut write).await?;
            Ok::<(), RelayError>(())
        } => result?,
    }
    Ok(())
}

async fn forward_first_frame(
    runner: &mut (impl AsyncBufRead + Unpin),
    worker: &mut (impl AsyncWrite + Unpin),
) -> io::Result<()> {
    let length = runner.read_u32().await?;
    if !(1..=MAX_FRAME_BYTES).contains(&(length as usize)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid runner frame length",
        ));
    }
    worker.write_u32(length).await?;
    let mut frame = runner.take(u64::from(length));
    if tokio_io::copy_buf(&mut frame, worker).await? != u64::from(length) {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::{
        io::{DuplexStream, duplex, split},
        time::timeout,
    };

    use super::*;

    async fn exercise_backpressure(sender: &mut DuplexStream, peer: &mut DuplexStream) {
        const PIPE_BYTES: usize = 64;
        let demand = [7; RELAY_BUFFER_BYTES + PIPE_BYTES * 2 + 1];
        let mut sent = 0;
        assert!(
            timeout(Duration::from_millis(30), async {
                while sent < demand.len() {
                    sent += sender.write(&demand[sent..]).await.unwrap();
                }
            })
            .await
            .is_err()
        );
        assert!((PIPE_BYTES..demand.len()).contains(&sent));
        let mut received = vec![0; sent];
        peer.read_exact(&mut received).await.unwrap();
        assert_eq!(received, demand[..sent]);
    }

    #[tokio::test(start_paused = true)]
    async fn attachment_relay_applies_backpressure_in_both_directions() {
        let (mut worker, relay_worker) = duplex(64);
        let (mut runner, relay_runner) = duplex(64);
        let (stdout, stdin) = split(relay_runner);
        let relay = tokio::spawn(relay(
            relay_worker,
            RunnerIo {
                stdin: Box::new(stdin),
                stdout: Box::new(stdout),
            },
            Instant::now() + Duration::from_secs(1),
        ));
        runner.write_all(b"\0\0\0\x01R").await.unwrap();
        let mut first = [0; 5];
        worker.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"\0\0\0\x01R");
        exercise_backpressure(&mut worker, &mut runner).await;
        exercise_backpressure(&mut runner, &mut worker).await;
        drop(worker);
        relay.await.unwrap().unwrap();
        assert_eq!(runner.read(&mut [0]).await.unwrap(), 0);
        assert!(runner.write_all(b"closed").await.is_err());
    }
}
