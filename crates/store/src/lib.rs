use std::time::Duration;

use sqlx::{
    AssertSqlSafe, Either, Executor, PgConnection, PgPool, Row, SqlStr,
    migrate::{Migrate, MigrateError, Migrator},
    postgres::{PgAdvisoryLock, PgAdvisoryLockKey, PgPoolOptions},
    query_scalar, raw_sql,
};
use thiserror::Error;

pub mod admin;
pub mod applications;
pub mod box_capacity;
pub mod catalog;
pub mod costs;
pub mod events;
pub mod evidence;
pub mod execution;
pub mod gateway;
pub mod ledger;
pub mod limit_waits;
pub mod mcp_tasks;
pub mod notifications;
pub mod plugins;
pub mod profiles;
pub mod provider_capacity;
pub mod provider_key_check;
pub mod retention;
pub mod run_anomalies;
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
#[cfg(any(test, feature = "test-support"))]
pub mod test_database;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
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
    #[error("the saved turn and tool outcome exceed the durable step limit")]
    ResumeTooLarge,
    #[error("inconsistent execution ledger balance")]
    LedgerInvariant,
    #[error("gateway grant could not be sealed or opened")]
    GatewaySecret,
    #[error("gateway approval confirmation unavailable")]
    GatewayConfirmationUnavailable,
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
    PgPoolOptions::new()
        .after_release(|conn, _| Box::pin(outside_transaction(conn)))
        .connect(url)
        .await
        .map_err(StoreError::Connect)
}

// sqlx 0.8 counts a transaction only after BEGIN has been answered. A future
// dropped while waiting for that answer (an HTTP client disconnecting during
// `pool.begin()`, say) therefore queues no ROLLBACK, and the connection returns
// to the pool inside the transaction: the next borrower's BEGIN is ignored and
// its writes fail in a read-only snapshot. The server is asked directly instead:
// within an open transaction a new statement starts later than the transaction.
// It must be one simple-protocol message: a prepared statement's Bind and
// Execute restamp the statement after its Parse began the implicit transaction,
// so the comparison would fail on idle connections too and discard them.
async fn outside_transaction(conn: &mut PgConnection) -> Result<bool, sqlx::Error> {
    conn.fetch_one("SELECT statement_timestamp() = transaction_timestamp()")
        .await?
        .try_get(0)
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
        if !conn
            .list_applied_migrations(&MIGRATOR.table_name)
            .await?
            .iter()
            .any(|m| m.version == 151)
        {
            MIGRATOR.run_direct(Some(150), conn, false).await?;
            activate_ledger(conn).await?;
        }
        MIGRATOR.run_direct(None, conn, false).await
    }
    .await;
    let release = guard.release_now().await;
    result?;
    release?;
    Ok(())
}

// Check schema 0150 with the same code as the pre-deploy CLI. SQLx applies
// 0151 in a savepoint so the barrier spans validation and the version insert.
async fn activate_ledger(conn: &mut PgConnection) -> Result<(), MigrateError> {
    use sqlx::Connection as _;
    let mut tx = conn.begin().await?;
    // Keep reads and worker renewals available during catalog validation.
    sqlx::query("LOCK TABLE application IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    let report = admin::readiness::inspect(&mut tx)
        .await
        .map_err(|e| MigrateError::Source(e.into()))?;
    if let Some(blocked) = report.applications.iter().find(|a| !a.blockers.is_empty()) {
        let id = blocked.application_id.0;
        let reasons = blocked.blockers.join(", ");
        return Err(MigrateError::Source(
            format!(
                "Cannot activate root-ledger-v2 for {id}. {reasons}. Run execution-readiness for the complete report."
            )
            .into(),
        ));
    }
    sqlx::query("LOCK TABLE worker_registration IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    if !report.applications.is_empty() && !execution::ledger_fleet_ready(&mut tx).await? {
        return Err(MigrateError::Source(
            "Worker fleet changed during activation. Run execution-readiness again.".into(),
        ));
    }
    MIGRATOR.run_direct(Some(151), &mut *tx, false).await?;
    tx.commit().await?;
    Ok(())
}

async fn repair_pending_indexes(
    conn: &mut PgConnection,
    migrator: &Migrator,
) -> Result<(), MigrateError> {
    conn.ensure_migrations_table(&migrator.table_name).await?;
    if let Some(version) = conn.dirty_version(&migrator.table_name).await? {
        return Err(MigrateError::Dirty(version));
    }
    let applied = conn.list_applied_migrations(&migrator.table_name).await?;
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
        let Some(index) = concurrent_index(migration.sql.as_str()) else {
            continue;
        };
        let existing: Option<(String, bool)> = sqlx::query_as(
            "SELECT format('%I.%I',n.nspname,c.relname),i.indisvalid
             FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
             JOIN pg_catalog.pg_index i ON i.indexrelid=c.oid
             WHERE n.nspname=current_schema() AND c.relname=$1",
        )
        .bind(&index.name)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((qualified, valid)) = existing else {
            continue;
        };
        if !index.matches(conn, &qualified).await? {
            return Err(MigrateError::Source(
                format!(
                    "index {qualified} conflicts with migration {}",
                    migration.version
                )
                .into(),
            ));
        }
        if valid {
            // The build committed but the ledger insert did not. Let SQLx
            // record the original checksum without building a second index.
            let mut completed = migration.clone();
            completed.sql = SqlStr::from_static("SELECT 1");
            conn.apply(&migrator.table_name, &completed).await?;
        } else {
            raw_sql(AssertSqlSafe(format!(
                "DROP INDEX CONCURRENTLY {qualified}"
            )))
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}

struct ConcurrentIndex<'a> {
    name: String,
    table: &'a str,
    unique: bool,
    keys: &'a str,
}

impl ConcurrentIndex<'_> {
    async fn matches(&self, conn: &mut PgConnection, qualified: &str) -> Result<bool, sqlx::Error> {
        use sqlx::Connection as _;
        // Have PostgreSQL normalize casts, predicates and ordering on an empty
        // copy. Only the name and table prefix differ in the deparsed DDL.
        let mut tx = conn.begin().await?;
        let unique = if self.unique { "UNIQUE" } else { "" };
        raw_sql(AssertSqlSafe(format!(
            "CREATE TEMP TABLE patina_index_probe (LIKE {});
            CREATE {unique} INDEX patina_expected ON patina_index_probe {}",
            self.table, self.keys
        )))
        .execute(&mut *tx)
        .await?;
        let matches = query_scalar(
            "SELECT actual.indrelid=to_regclass($2) AND actual.indisunique=expected.indisunique
               AND split_part(pg_get_indexdef(actual.indexrelid),' USING ',2)
                 = split_part(pg_get_indexdef(expected.indexrelid),' USING ',2)
             FROM pg_index actual,pg_index expected
             WHERE actual.indexrelid=$1::regclass AND expected.indexrelid='pg_temp.patina_expected'::regclass",
        )
        .bind(qualified)
        .bind(self.table)
        .fetch_one(&mut *tx)
        .await?;
        tx.rollback().await?;
        Ok(matches)
    }
}

// Only a standalone concurrent CREATE can be acknowledged as a whole migration.
fn concurrent_index(mut sql: &str) -> Option<ConcurrentIndex<'_>> {
    while let Some(comment) = sql.trim_start().strip_prefix("--") {
        sql = comment.split_once('\n')?.1;
    }
    let statement = sql.trim().trim_end_matches(';');
    if statement.contains(';') {
        return None;
    }
    let (prefix, keys) = statement.split_at(statement.find('(')?);
    let mut words = prefix.split_whitespace().peekable();
    if !words.next()?.eq_ignore_ascii_case("create") {
        return None;
    }
    let unique = words
        .next_if(|word| word.eq_ignore_ascii_case("unique"))
        .is_some();
    if !words.next()?.eq_ignore_ascii_case("index")
        || !words.next()?.eq_ignore_ascii_case("concurrently")
    {
        return None;
    }
    if words
        .next_if(|word| word.eq_ignore_ascii_case("if"))
        .is_some()
        && (!words.next()?.eq_ignore_ascii_case("not")
            || !words.next()?.eq_ignore_ascii_case("exists"))
    {
        return None;
    }
    let name = words.next()?.to_ascii_lowercase();
    if !words.next()?.eq_ignore_ascii_case("on") {
        return None;
    }
    let table = words.next()?;
    if words.next().is_some()
        || ![name.as_str(), table]
            .iter()
            .all(|word| word.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
    {
        return None;
    }
    Some(ConcurrentIndex {
        name,
        table,
        unique,
        keys,
    })
}

#[cfg(test)]
mod migration_tests {
    use std::error::Error;

    use sqlx::{Connection as _, query, query_as};
    use uuid::Uuid;

    use super::*;

    #[tokio::test]
    async fn repairs_only_invalid_indexes_from_pending_migrations() -> Result<(), Box<dyn Error>> {
        let url = crate::test_database::url().await?;
        let mut conn = PgConnection::connect(url)
            .await
            .map_err(|_| "test database connection failed")?;
        let schema = format!("repair_{}", Uuid::now_v7().simple());
        query(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&mut conn)
            .await?;
        let result = check_pending_index_repair(&mut conn, &schema).await;
        query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&mut conn)
            .await?;
        result
    }

    async fn check_pending_index_repair(
        conn: &mut PgConnection,
        schema: &str,
    ) -> Result<(), Box<dyn Error>> {
        raw_sql(AssertSqlSafe(format!(
            "SET search_path TO {schema}, pg_catalog;
             CREATE TABLE sample (value integer);
             INSERT INTO sample VALUES (1), (1);"
        )))
        .execute(&mut *conn)
        .await?;
        for name in [
            "run_unretained_scrub_idx",
            "session_profile_id_idx",
            "unrelated_idx",
        ] {
            let error = query(AssertSqlSafe(format!(
                "CREATE UNIQUE INDEX CONCURRENTLY {name} ON sample (value)"
            )))
            .execute(&mut *conn)
            .await
            .unwrap_err();
            assert_eq!(
                error.as_database_error().unwrap().code().as_deref(),
                Some("23505")
            );
        }
        conn.ensure_migrations_table(&MIGRATOR.table_name).await?;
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
        let mut migrator = Migrator {
            migrations: MIGRATOR.migrations.clone(),
            ..Migrator::DEFAULT
        };
        let index = migrator
            .migrations
            .to_mut()
            .iter_mut()
            .find(|m| m.version == 37)
            .unwrap();
        index.sql = SqlStr::from_static(
            "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS run_unretained_scrub_idx
                     ON sample(value)",
        );
        repair_pending_indexes(conn, &migrator).await?;
        let remaining: Vec<(String, bool)> = query_as(indexes).fetch_all(&mut *conn).await?;
        assert_eq!(before.len(), 3);
        assert!(before.iter().all(|(_, valid)| !valid));
        assert_eq!(remaining, before[1..]);

        query("DELETE FROM sample").execute(&mut *conn).await?;
        query("CREATE UNIQUE INDEX CONCURRENTLY run_unretained_scrub_idx ON sample (value)")
            .execute(&mut *conn)
            .await?;
        repair_pending_indexes(conn, &migrator).await?;
        let after: Vec<(String, bool)> = query_as(indexes).fetch_all(&mut *conn).await?;
        assert_eq!(after[0], ("run_unretained_scrub_idx".into(), true));
        assert_eq!(after[1..], remaining);
        Ok(())
    }
}
pub mod teams;
