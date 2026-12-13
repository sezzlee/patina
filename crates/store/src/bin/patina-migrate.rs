use std::{env, process::ExitCode};

use patina_store::{
    baseline::{AdoptBaseline, BaselineError, adopt_prisma_baseline},
    migrate_connection,
};
use sqlx::{Connection as _, PgConnection, query};
use thiserror::Error;

#[derive(Debug, Error)]
enum CommandError {
    #[error("usage: patina-migrate adopt-prisma-baseline | apply")]
    Usage,
    #[error("DATABASE_URL must be set")]
    Configuration,
    #[error("could not connect to PostgreSQL or set the migration search path")]
    Connection,
    #[error(transparent)]
    Baseline(#[from] BaselineError),
    #[error("could not apply Rust migrations; inspect the database and migration ledger")]
    Apply,
    #[error("run adopt-prisma-baseline before applying migrations to this Prisma database")]
    AdoptionRequired,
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
    let adopt = match command.to_str() {
        Some("adopt-prisma-baseline") => true,
        Some("apply") => false,
        _ => return Err(CommandError::Usage),
    };
    let url = env::var("DATABASE_URL").map_err(|_| CommandError::Configuration)?;
    let mut conn = PgConnection::connect(&url)
        .await
        .map_err(|_| CommandError::Connection)?;
    drop(url);
    if adopt {
        match adopt_prisma_baseline(&mut conn).await? {
            AdoptBaseline::Recorded => println!("Recorded Rust baseline migration 1."),
            AdoptBaseline::AlreadyRecorded => {
                println!("Rust baseline migration 1 is already recorded.");
            }
        }
    } else {
        query("SET search_path TO public, pg_catalog, pg_temp")
            .execute(&mut conn)
            .await
            .map_err(|_| CommandError::Connection)?;
        require_adopted_prisma(&mut conn).await?;
        migrate_connection(&mut conn)
            .await
            .map_err(|_| CommandError::Apply)?;
        println!("Rust migrations are applied.");
    }
    Ok(())
}

async fn require_adopted_prisma(conn: &mut PgConnection) -> Result<(), CommandError> {
    let prisma: bool =
        sqlx::query_scalar("SELECT to_regclass('public._prisma_migrations') IS NOT NULL")
            .fetch_one(&mut *conn)
            .await
            .map_err(|_| CommandError::Apply)?;
    if !prisma {
        return Ok(());
    }
    let ledger: bool =
        sqlx::query_scalar("SELECT to_regclass('public._sqlx_migrations') IS NOT NULL")
            .fetch_one(&mut *conn)
            .await
            .map_err(|_| CommandError::Apply)?;
    if !ledger {
        return Err(CommandError::AdoptionRequired);
    }
    let adopted: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM public._sqlx_migrations WHERE version = 1 AND success)",
    )
    .fetch_one(conn)
    .await
    .map_err(|_| CommandError::Apply)?;
    if !adopted {
        return Err(CommandError::AdoptionRequired);
    }
    Ok(())
}
