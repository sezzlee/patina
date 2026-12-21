mod environment;

use std::process::ExitCode;

use patina_api::{LiveBoardHub, database_ready, router_with_live_board};
use patina_object_store::ObjectStoreError;
use patina_store::notifications::{self, Notification, RunWakeups};
use thiserror::Error;
use tokio::{net::TcpListener, signal};

use environment::Environment;

#[derive(Debug, Error)]
enum StartupError {
    #[error(transparent)]
    Environment(#[from] environment::ConfigError),
    #[error(transparent)]
    Listen(#[from] notifications::ListenConfigError),
    #[error(
        "Migration 0181 blocked. Finish or cancel work on older policies, resolve runs needing attention and close their roots with the previous worker."
    )]
    UnfinishedWork,
    #[error("Database migration failed.")]
    Migration,
    #[error("database connection failed")]
    Database,
    #[error(transparent)]
    ObjectStore(#[from] ObjectStoreError),
    #[error("failed to bind the HTTP listener")]
    Bind,
    #[error("failed to register shutdown signals")]
    Signal,
    #[error("HTTP server failed")]
    Serve,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().json().init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "API stopped");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), StartupError> {
    let config = Environment::load()?;
    let listen_url = notifications::listen_url(&config.database_url)?;
    let objects = patina_object_store::from_env()?;
    let pool = patina_store::connect(&config.database_url)
        .await
        .map_err(|_| StartupError::Database)?;
    if !database_ready(&pool).await {
        return Err(StartupError::Database);
    }
    patina_store::migrate(&pool)
        .await
        .map_err(|error| match error {
            patina_store::StoreError::Migrate(source)
                if source.to_string().contains("0181 blocked by") =>
            {
                StartupError::UnfinishedWork
            }
            _ => StartupError::Migration,
        })?;
    if let Some(store) = &objects {
        store.probe().await?;
    }
    let listener = TcpListener::bind((config.host.as_str(), config.port))
        .await
        .map_err(|_| StartupError::Bind)?;
    let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())
        .map_err(|_| StartupError::Signal)?;
    let mut interrupt = signal::unix::signal(signal::unix::SignalKind::interrupt())
        .map_err(|_| StartupError::Signal)?;
    let wakeups = RunWakeups::default();
    let live_board = LiveBoardHub::default();
    let mut listener_tasks = tokio::task::JoinSet::new();
    if let Some(url) = listen_url {
        let wakeups = wakeups.clone();
        let live_board = live_board.clone();
        listener_tasks.spawn(async move {
            let channels = [
                notifications::RUN_EVENT,
                notifications::BOX_CAPACITY,
                notifications::DISPATCH,
                notifications::RUN_CANCEL,
            ];
            notifications::listen(&url, &channels, |hint| match hint {
                Notification::Connected => {
                    wakeups.wake_all();
                    live_board.notify_capacity();
                }
                Notification::BoxCapacity => live_board.notify_capacity(),
                Notification::RunEvent(run_id) => {
                    wakeups.wake(run_id);
                    live_board.notify();
                }
                Notification::Dispatch | Notification::RunCancel(_) => live_board.notify(),
                Notification::Workflow(_) => {}
            })
            .await;
        });
    }
    tracing::info!(port = config.port, "API listening");
    axum::serve(
        listener,
        router_with_live_board(
            pool.clone(),
            patina_api::EVENT_POLL,
            config
                .admin_api_key
                .as_deref()
                .map(|panel| patina_api::AdminKeys {
                    panel,
                    mcp: config.admin_mcp_api_key.as_deref(),
                }),
            config.provider_keys,
            objects,
            wakeups,
            live_board.clone(),
        )
        .layer(axum::Extension(config.marketplace)),
    )
    .with_graceful_shutdown(async move {
        tokio::select! {
            _ = terminate.recv() => {},
            _ = interrupt.recv() => {},
        }
        live_board.shutdown();
    })
    .await
    .map_err(|_| StartupError::Serve)?;
    listener_tasks.shutdown().await;
    pool.close().await;
    Ok(())
}
