use sqlx::{
    Connection as _, PgConnection,
    migrate::{Migrate as _, MigrateError},
    query, query_as, query_scalar,
};
use thiserror::Error;

use crate::MIGRATOR;

// Names and SHA-256 checksums at parent commit 883e0d1, the source of migration 1.
const PRISMA_HISTORY: &str = include_str!("prisma_baseline.txt");
const BASELINE_VERSION: i64 = 1;
const PUBLIC_TABLES: &[&str] = &[
    "allocation_write_key",
    "api_key",
    "application",
    "application_profile",
    "attempt",
    "credit_allocation",
    "credit_budget",
    "credit_entry",
    "credit_observation",
    "credit_reservation",
    "credit_write_key",
    "deleted_run_quota",
    "dispatch_credential",
    "dispatch_credential_audit",
    "dispatch_profile",
    "dispatch_quota",
    "dispatch_quota_attempt",
    "dispatch_scheduler_pool",
    "gateway_operation",
    "maintenance_receipt",
    "native_checkpoint_bundle",
    "native_session_copy",
    "outbox",
    "profile",
    "profile_revision",
    "provider_key",
    "route_policy",
    "route_policy_member",
    "run",
    "run_approval",
    "run_event",
    "runner_host",
    "runner_reservation",
    "session",
    "session_file",
    "settlement_backfill",
    "settlement_capture",
    "settlement_record",
    "settlement_watermark",
    "submission_receipt",
    "submission_receipt_backfill",
    "subscription_account",
    "work",
    "work_checkpoint",
    "work_command",
    "work_credit_entry",
    "work_credit_reservation",
    "work_segment",
    "work_tenant_deletion",
    "worker_registration",
    "workflow",
    "workflow_event",
    "workflow_invocation",
    "_prisma_migrations",
];
const QUEUE_TABLES: &[&str] = &[
    "bam",
    "instance",
    "job",
    "job_common",
    "job_dependency",
    "queue",
    "queue_stats",
    "schedule",
    "subscription",
    "version",
    "warning",
];
const REQUIRED_TRIGGERS: &[&str] = &[
    "attempt.attempt_bind_credit_hold",
    "run.run_close_credit_hold",
    "run.run_requires_credit_hold",
    "run.settlement_run_terminal",
    "credit_reservation.settlement_credit_revision",
];
const REQUIRED_COLUMNS: &[&str] = &[
    "application.id:uuid",
    "run.application_id:uuid",
    "run.session_id:uuid",
    "run.fence:int4",
    "run.lease_expires_at:timestamptz",
    "run_event.seq:int4",
    "session.application_id:uuid",
    "session_file.path:text",
    "credit_reservation.status:text",
    "settlement_record.application_id:uuid",
];

#[derive(Debug, Error)]
pub enum BaselineError {
    #[error("migration 1 is missing from the embedded Rust migrations")]
    MissingBaseline,
    #[error("the complete, successful Prisma history does not match migration 1")]
    PrismaHistory,
    #[error("required table {schema}.{table} is missing")]
    MissingTable { schema: String, table: String },
    #[error("required baseline column {0} is missing or has a different type")]
    InvalidColumn(String),
    #[error("required baseline trigger {0} is missing or disabled")]
    MissingTrigger(String),
    #[error("the SQLx ledger exists but does not contain a successful, matching baseline")]
    SqlxHistory,
    #[error("could not query or record the baseline")]
    Database(#[from] sqlx::Error),
    #[error("could not acquire or release the SQLx migration lock or initialize its ledger")]
    Migration(#[from] MigrateError),
}

#[derive(Debug, PartialEq, Eq)]
pub enum AdoptBaseline {
    Recorded,
    AlreadyRecorded,
}

/// Records migration 1 on a previously migrated TypeScript database without executing its SQL.
///
/// # Errors
///
/// Refuses incomplete or different migration history, missing schema objects, and inconsistent
/// `SQLx` state. If the operation fails, close the connection before returning it to any pool.
pub async fn adopt_prisma_baseline(
    conn: &mut PgConnection,
) -> Result<AdoptBaseline, BaselineError> {
    conn.lock().await?;
    let result = adopt_in_schema(conn, "public", "pgboss").await;
    let unlocked = conn.unlock().await;
    let outcome = result?;
    unlocked?;
    Ok(outcome)
}

async fn adopt_in_schema(
    conn: &mut PgConnection,
    schema: &str,
    queue_schema: &str,
) -> Result<AdoptBaseline, BaselineError> {
    let baseline = MIGRATOR
        .iter()
        .find(|migration| migration.version == BASELINE_VERSION)
        .ok_or(BaselineError::MissingBaseline)?;
    let mut tx = conn.begin().await?;
    // Keep the target schema first for SQLx's unqualified CREATE TABLE.
    query("SELECT set_config('search_path', format('%I, pg_catalog, pg_temp', $1::text), true)")
        .bind(schema)
        .execute(&mut *tx)
        .await?;
    require_tables(&mut tx, schema, PUBLIC_TABLES).await?;
    require_tables(&mut tx, queue_schema, QUEUE_TABLES).await?;
    query("LOCK TABLE _prisma_migrations IN SHARE MODE")
        .execute(&mut *tx)
        .await?;
    verify_prisma_history(&mut tx).await?;
    verify_columns(&mut tx, schema).await?;
    verify_triggers(&mut tx, schema).await?;
    tx.ensure_migrations_table().await?;
    let ledger: Vec<(i64, bool, Vec<u8>)> =
        query_as("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&mut *tx)
            .await?;
    if let Some((version, success, checksum)) = ledger.first() {
        if *version != BASELINE_VERSION
            || !*success
            || checksum.as_slice() != baseline.checksum.as_ref()
        {
            return Err(BaselineError::SqlxHistory);
        }
        tx.commit().await?;
        return Ok(AdoptBaseline::AlreadyRecorded);
    }
    query(
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
         VALUES ($1, $2, TRUE, $3, 0)",
    )
    .bind(baseline.version)
    .bind(baseline.description.as_ref())
    .bind(baseline.checksum.as_ref())
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(AdoptBaseline::Recorded)
}

async fn require_tables(
    conn: &mut PgConnection,
    schema: &str,
    required: &[&str],
) -> Result<(), BaselineError> {
    let missing: Option<String> = query_scalar(
        "SELECT expected FROM unnest($2::text[]) AS tables(expected)
         WHERE NOT EXISTS (
           SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = $1 AND c.relname = expected AND c.relkind IN ('r', 'p')
         ) LIMIT 1",
    )
    .bind(schema)
    .bind(required)
    .fetch_optional(conn)
    .await?;
    match missing {
        Some(table) => Err(BaselineError::MissingTable {
            schema: schema.into(),
            table,
        }),
        None => Ok(()),
    }
}

async fn verify_prisma_history(conn: &mut PgConnection) -> Result<(), BaselineError> {
    let rows: Vec<(String, String, bool)> = query_as(
        "SELECT migration_name, checksum, finished_at IS NOT NULL AND rolled_back_at IS NULL
         FROM _prisma_migrations ORDER BY migration_name COLLATE \"C\"",
    )
    .fetch_all(conn)
    .await?;
    if rows.len() == PRISMA_HISTORY.lines().count()
        && rows
            .iter()
            .zip(PRISMA_HISTORY.lines())
            .all(|((name, checksum, applied), entry)| {
                *applied && entry.split_once(' ') == Some((name.as_str(), checksum.as_str()))
            })
    {
        Ok(())
    } else {
        Err(BaselineError::PrismaHistory)
    }
}

async fn verify_triggers(conn: &mut PgConnection, schema: &str) -> Result<(), BaselineError> {
    let missing: Option<String> = query_scalar(
        "SELECT expected FROM unnest($2::text[]) AS triggers(expected)
         WHERE NOT EXISTS (
           SELECT 1 FROM pg_catalog.pg_trigger t
           JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
           JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = $1 AND c.relname = split_part(expected, '.', 1)
             AND t.tgname = split_part(expected, '.', 2) AND t.tgenabled IN ('O', 'A')
         ) LIMIT 1",
    )
    .bind(schema)
    .bind(REQUIRED_TRIGGERS)
    .fetch_optional(conn)
    .await?;
    match missing {
        Some(trigger) => Err(BaselineError::MissingTrigger(trigger)),
        None => Ok(()),
    }
}

async fn verify_columns(conn: &mut PgConnection, schema: &str) -> Result<(), BaselineError> {
    let missing: Option<String> = query_scalar(
        "SELECT expected FROM unnest($2::text[]) AS columns(expected)
         WHERE NOT EXISTS (
           SELECT 1 FROM pg_catalog.pg_attribute a
           JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
           JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = $1 AND c.relname = split_part(expected, '.', 1)
             AND a.attname = split_part(split_part(expected, ':', 1), '.', 2)
             AND a.attnum > 0 AND NOT a.attisdropped
             AND a.atttypid = to_regtype('pg_catalog.' || split_part(expected, ':', 2))
         ) LIMIT 1",
    )
    .bind(schema)
    .bind(REQUIRED_COLUMNS)
    .fetch_optional(conn)
    .await?;
    match missing {
        Some(column) => Err(BaselineError::InvalidColumn(column)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests;
