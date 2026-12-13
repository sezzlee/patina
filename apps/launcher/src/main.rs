mod attachment;
mod backend;
mod config;
mod control;
mod lease;
mod network;
mod sbx;
mod socket_lock;

#[cfg(test)]
mod tests;

use std::{io, process::ExitCode, sync::Arc};

use thiserror::Error;
use tokio::signal::unix::{SignalKind, signal};

use crate::{
    config::{Config, ConfigError, ControlToken},
    lease::{Leases, ReconcileError},
    sbx::{SbxBackend, SbxError},
    socket_lock::{LockedSocket, SocketError},
};

#[derive(Debug, Error)]
enum MainError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Socket(#[from] SocketError),
    #[error(transparent)]
    Reconcile(#[from] ReconcileError),
    #[error("sandbox daemon preflight failed: {0}")]
    Sandbox(#[from] SbxError),
    #[error("could not register launcher shutdown signals")]
    Signal(#[source] io::Error),
    #[error("launcher stopped accepting control connections")]
    Serve(#[source] io::Error),
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().json().init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(outcome = %error, "launcher stopped");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), MainError> {
    let config = Config::from_env()?;
    let token = Arc::new(ControlToken::read(&config.token_file)?);
    let mut terminate = signal(SignalKind::terminate()).map_err(MainError::Signal)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(MainError::Signal)?;
    let socket = LockedSocket::bind(&config.socket).await?;
    let backend = SbxBackend::new(
        config.sbx_binary,
        config.sbx_socket,
        &config.deployment,
        config.sbx_kit,
    );
    backend.preflight().await?;
    let leases = Leases::start(Arc::new(backend), config.deployment, config.limits).await?;
    let serving = control::serve(&socket.listener, Arc::clone(&leases), token, async {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
    .await;
    leases.shutdown().await?;
    serving.map_err(MainError::Serve)
}
