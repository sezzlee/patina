mod box_tools;
mod child;
mod results;
mod session;
#[cfg(target_os = "linux")]
pub mod supervisor;
#[cfg(test)]
mod tests;
pub mod workspace;

use std::{io, time::Duration};

use patina_execution::{Bootstrap, BootstrapError, Limits, WireError, deadline_within};
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::UnixStream,
    time::{Instant, timeout_at},
};

pub use session::RunnerError;

#[derive(Debug, Error)]
pub enum StartupError {
    #[error(transparent)]
    Bootstrap(#[from] BootstrapError),
    #[error("invalid runner lease watchdog")]
    Lease,
    #[error("runner startup timed out")]
    Timeout,
    #[error("runner startup I/O failed")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Protocol(#[from] WireError),
    #[error(transparent)]
    Session(#[from] RunnerError),
}

pub async fn serve(
    mut input: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin,
) -> Result<(), StartupError> {
    let start = Instant::now();
    let bootstrap = timeout_at(
        start + Limits::default().handshake,
        Bootstrap::read(&mut input),
    )
    .await
    .map_err(|_| StartupError::Timeout)??;
    bootstrap.limits.validate()?;
    let lease_deadline = start
        .checked_add(Duration::from_millis(bootstrap.lease_ms))
        .filter(|deadline| *deadline > Instant::now())
        .ok_or(StartupError::Lease)?;
    let attach_deadline = deadline_within(lease_deadline, bootstrap.limits.handshake);
    if let Some(path) = &bootstrap.socket {
        let socket = timeout_at(attach_deadline, UnixStream::connect(path))
            .await
            .map_err(|_| StartupError::Timeout)??;
        run_session(
            socket.into_split(),
            bootstrap,
            lease_deadline,
            attach_deadline,
        )
        .await
    } else {
        run_session((input, output), bootstrap, lease_deadline, attach_deadline).await
    }
}

async fn run_session(
    io: (impl AsyncRead + Unpin, impl AsyncWrite + Unpin),
    bootstrap: Bootstrap,
    lease_deadline: Instant,
    attach_deadline: Instant,
) -> Result<(), StartupError> {
    #[cfg(target_os = "linux")]
    rustix::process::set_child_subreaper(Some(rustix::process::Pid::INIT))
        .map_err(io::Error::from)?;
    let (workspace, agent, results_parent) = workspace::prepare()?;
    let result = session::serve(
        io,
        bootstrap.lease,
        &bootstrap.token,
        lease_deadline,
        attach_deadline,
        session::Options {
            limits: bootstrap.limits,
            diagnostic: child::diagnostic,
            workspace,
            agent,
            results_parent,
        },
    )
    .await;
    #[cfg(target_os = "linux")]
    if matches!(result, Err(RunnerError::Cleanup)) {
        // All operations have joined. Only abandoned descendants can remain.
        let _ = supervisor::reap(std::time::Instant::now().checked_add(bootstrap.limits.stall));
    }
    match result {
        Ok(()) | Err(RunnerError::Wire(WireError::Disconnected)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}
