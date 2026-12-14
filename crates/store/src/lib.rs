use std::time::Duration;

use sqlx::{
    Either, PgConnection, PgPool,
    migrate::{Migrate, MigrateError, Migrator},
    postgres::{PgAdvisoryLock, PgAdvisoryLockKey},
    query_scalar, raw_sql,
};
use thiserror::Error;

pub mod admin;
pub mod applications;
pub mod box_capacity;
pub mod costs;
pub mod credits;
pub mod events;
pub mod execution;
pub mod gateway;
pub mod mcp_tasks;
pub mod notifications;
pub mod profiles;
pub mod provider_capacity;
pub mod retention;
pub mod run_control;
pub mod run_inputs;
pub mod run_messages;
pub mod run_results;
pub mod run_steps;
pub mod runs;
pub mod session_boxes;
pub mod session_files;
pub mod session_history;
pub mod sessions;
pub mod settlements;
pub mod skills;
pub mod submissions;
pub mod subscriptions;
pub mod usage;
pub mod workflows;

mod policy;
mod rows;

pub use policy::{EnvelopeViolation, PolicyRefusal, UnsupportedFeature};

static MIGRATOR: Migrator = Migrator {
    locking: false,
    ..sqlx::migrate!("./migrations")
};

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("gateway grant could not be sealed or opened")]
    GatewaySecret,
    #[error("could not connect to PostgreSQL")]
    Connect(#[source] sqlx::Error),
    #[error("could not run PostgreSQL migrations")]
    Migrate(#[source] sqlx::migrate::MigrateError),
    #[error("PostgreSQL store operation failed")]
    Query(#[from] sqlx::Error),
    #[error("invalid stored execution policy")]
    Policy(#[from] serde_json::Error),
    #[error("execution policy violates its schema")]
    InvalidPolicy,
    #[error("could not generate an application key")]
    ApplicationKeyRandomness,
}

pub async fn connect(url: &str) -> Result<PgPool, StoreError> {
    PgPool::connect(url).await.map_err(StoreError::Connect)
}

pub async fn migrate(pool: &PgPool) -> Result<(), StoreError> {
    let mut conn = pool
        .acquire()
        .await
        .map_err(|error| StoreError::Migrate(error.into()))?;
    // Cancellation can drop the future after PostgreSQL grants the session lock.
    conn.close_on_drop();
    migrate_connection(&mut conn)
        .await
        .map_err(StoreError::Migrate)
}

pub async fn migrate_connection(conn: &mut PgConnection) -> Result<(), MigrateError> {
    // Match SQLx's PostgreSQL migration lock key for this database.
    let key =
        query_scalar("SELECT 0x3d32ad9e::bigint * crc32(convert_to(current_database(), 'UTF8'))")
            .fetch_one(&mut *conn)
            .await?;
    let lock = PgAdvisoryLock::with_key(PgAdvisoryLockKey::BigInt(key));
    // A blocked lock query can hold a snapshot that CREATE INDEX CONCURRENTLY needs to drain.
    let mut guard = loop {
        match lock.try_acquire(&mut *conn).await? {
            Either::Left(guard) => break guard,
            Either::Right(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    };
    let result = async {
        let conn = guard.as_mut();
        repair_pending_indexes(conn, &MIGRATOR).await?;
        MIGRATOR.run_direct(conn).await
    }
    .await;
    let release = guard.release_now().await;
    result?;
    release?;
    Ok(())
}

async fn repair_pending_indexes(
    conn: &mut PgConnection,
    migrator: &Migrator,
) -> Result<(), MigrateError> {
    conn.ensure_migrations_table().await?;
    if let Some(version) = conn.dirty_version().await? {
        return Err(MigrateError::Dirty(version));
    }
    let applied = conn.list_applied_migrations().await?;
    for entry in &applied {
        let Some(migration) = migrator.iter().find(|m| m.version == entry.version) else {
            return Err(MigrateError::VersionMissing(entry.version));
        };
        if migration.checksum != entry.checksum {
            return Err(MigrateError::VersionMismatch(entry.version));
        }
    }
    for migration in migrator.iter().filter(|m| {
        m.no_tx
            && !m.migration_type.is_down_migration()
            && !applied.iter().any(|entry| entry.version == m.version)
    }) {
        for name in concurrent_index_names(&migration.sql) {
            let qualified: Option<String> = query_scalar(
                "SELECT format('%I.%I', n.nspname, c.relname)
                 FROM pg_catalog.pg_index i
                 JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = current_schema() AND c.relname = $1 AND NOT i.indisvalid",
            )
            .bind(&name)
            .fetch_optional(&mut *conn)
            .await?;
            if let Some(qualified) = qualified {
                raw_sql(&format!("DROP INDEX CONCURRENTLY IF EXISTS {qualified}"))
                    .execute(&mut *conn)
                    .await?;
                tracing::info!(index = name, "Dropped invalid migration index");
            }
        }
    }
    Ok(())
}

fn concurrent_index_names(sql: &str) -> Vec<String> {
    // Concurrent index migrations contain standalone CREATE INDEX statements.
    sql.split(';')
        .map(|mut statement| {
            while let Some(comment) = statement.trim_start().strip_prefix("--") {
                statement = comment.split_once('\n').map_or("", |(_, tail)| tail);
            }
            statement.trim()
        })
        .filter(|statement| !statement.is_empty())
        .map(|statement| {
            let mut words = statement.split_whitespace().peekable();
            if !words.next()?.eq_ignore_ascii_case("create") {
                return None;
            }
            let _ = words.next_if(|word| word.eq_ignore_ascii_case("unique"));
            for expected in ["index", "concurrently", "if", "not", "exists"] {
                if !words.next()?.eq_ignore_ascii_case(expected) {
                    return None;
                }
            }
            let name = words.next()?;
            let mut chars = name.chars();
            let first = chars.next()?;
            if !(first.is_ascii_alphabetic() || first == '_')
                || !chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$'))
                || !words.next()?.eq_ignore_ascii_case("on")
            {
                return None;
            }
            Some(name.to_ascii_lowercase())
        })
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default()
}

#[cfg(test)]
mod migration_tests {
    use std::{env, error::Error};

    use sqlx::{Connection as _, query, query_as};
    use uuid::Uuid;

    use super::*;

    #[tokio::test]
    async fn repairs_only_invalid_indexes_from_pending_migrations() -> Result<(), Box<dyn Error>> {
        let url = env::var("TEST_DATABASE_URL").map_err(|_| "TEST_DATABASE_URL is required")?;
        let mut conn = PgConnection::connect(&url)
            .await
            .map_err(|_| "test database connection failed")?;
        let schema = format!("repair_{}", Uuid::now_v7().simple());
        query(&format!("CREATE SCHEMA {schema}"))
            .execute(&mut conn)
            .await?;
        let result = check_pending_index_repair(&mut conn, &schema).await;
        query(&format!("DROP SCHEMA {schema} CASCADE"))
            .execute(&mut conn)
            .await?;
        result
    }

    async fn check_pending_index_repair(
        conn: &mut PgConnection,
        schema: &str,
    ) -> Result<(), Box<dyn Error>> {
        raw_sql(&format!(
            "SET search_path TO {schema}, pg_catalog;
             CREATE TABLE sample (value integer);
             INSERT INTO sample VALUES (1), (1);"
        ))
        .execute(&mut *conn)
        .await?;
        for name in [
            "run_unretained_scrub_idx",
            "session_profile_id_idx",
            "unrelated_idx",
        ] {
            let error = query(&format!(
                "CREATE UNIQUE INDEX CONCURRENTLY {name} ON sample (value)"
            ))
            .execute(&mut *conn)
            .await
            .unwrap_err();
            assert_eq!(
                error.as_database_error().unwrap().code().as_deref(),
                Some("23505")
            );
        }
        conn.ensure_migrations_table().await?;
        let applied = MIGRATOR.iter().find(|m| m.version == 38).unwrap();
        query(
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
             VALUES ($1, $2, true, $3, 0)",
        )
        .bind(applied.version)
        .bind(applied.description.as_ref())
        .bind(applied.checksum.as_ref())
        .execute(&mut *conn)
        .await?;
        let indexes = "SELECT c.relname::text, i.indisvalid FROM pg_index i
                       JOIN pg_class c ON c.oid = i.indexrelid
                       WHERE i.indrelid = 'sample'::regclass ORDER BY c.relname";
        let before: Vec<(String, bool)> = query_as(indexes).fetch_all(&mut *conn).await?;
        repair_pending_indexes(conn, &MIGRATOR).await?;
        let remaining: Vec<(String, bool)> = query_as(indexes).fetch_all(&mut *conn).await?;
        assert_eq!(before.len(), 3);
        assert!(before.iter().all(|(_, valid)| !valid));
        assert_eq!(remaining, before[1..]);

        query("CREATE INDEX CONCURRENTLY run_unretained_scrub_idx ON sample (value)")
            .execute(&mut *conn)
            .await?;
        repair_pending_indexes(conn, &MIGRATOR).await?;
        let after: Vec<(String, bool)> = query_as(indexes).fetch_all(&mut *conn).await?;
        assert_eq!(after[0], ("run_unretained_scrub_idx".into(), true));
        assert_eq!(after[1..], remaining);
        Ok(())
    }
}
