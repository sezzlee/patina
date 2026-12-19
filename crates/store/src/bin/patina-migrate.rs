use std::{env, process::ExitCode};

use patina_store::migrate_connection;
use sqlx::{Connection as _, PgConnection, query};
use thiserror::Error;

#[derive(Debug, Error)]
enum CommandError {
    #[error("usage: patina-migrate apply")]
    Usage,
    #[error("DATABASE_URL must be set")]
    Configuration,
    #[error("could not connect to PostgreSQL or set the migration search path")]
    Connection,
    #[error(
        "could not apply Rust migrations. Check the migration ledger. For the root-ledger-v2 upgrade, run execution-readiness on schema 0150 and resolve all blockers"
    )]
    Apply,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), CommandError> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let [command] = args.as_slice() else {
        return Err(CommandError::Usage);
    };
    if command != "apply" {
        return Err(CommandError::Usage);
    }
    let url = env::var("DATABASE_URL").map_err(|_| CommandError::Configuration)?;
    let mut conn = PgConnection::connect(&url)
        .await
        .map_err(|_| CommandError::Connection)?;
    drop(url);
    query("SET search_path TO public, pg_catalog, pg_temp")
        .execute(&mut conn)
        .await
        .map_err(|_| CommandError::Connection)?;
    migrate_connection(&mut conn)
        .await
        .map_err(|_| CommandError::Apply)?;
    println!("Rust migrations are applied.");
    Ok(())
}
