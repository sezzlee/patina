use std::time::Duration;

use sqlx::{
    AssertSqlSafe, Either, PgConnection, PgPool, SqlStr,
    migrate::{Migrate, MigrateError, Migrator},
    postgres::{PgAdvisoryLock, PgAdvisoryLockKey},
    query_scalar, raw_sql,
};

use crate::{StoreError, execution, ledger::authority::readiness};

pub(crate) static MIGRATOR: Migrator = Migrator {
    locking: false,
    ..sqlx::migrate!("./migrations")
};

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
    let report = readiness::inspect(&mut tx)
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
mod tests;
