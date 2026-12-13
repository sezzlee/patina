use std::{env, error::Error};

use patina_store::{StoreError, connect, migrate};
use sqlx::{migrate::MigrateError, postgres::PgPoolOptions, query_as, query_scalar, raw_sql};

#[tokio::test]
async fn applies_migrations_to_postgres() -> Result<(), Box<dyn Error>> {
    let url = env::var("TEST_DATABASE_URL")
        .map_err(|_| "set TEST_DATABASE_URL to run the PostgreSQL integration test")?;
    let pool = connect(&url)
        .await
        .map_err(|_| "could not connect to PostgreSQL using TEST_DATABASE_URL")?;

    tokio::try_join!(migrate(&pool), migrate(&pool))?;

    let applied: Vec<i64> = query_scalar(
        "SELECT version FROM _sqlx_migrations WHERE version BETWEEN 1 AND 3 AND success ORDER BY version",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(applied, [1, 2, 3]);
    let indexes: Vec<String> = query_scalar(
        "SELECT indexrelid::regclass::text FROM pg_index
         WHERE indisvalid AND indexrelid IN
            (to_regclass('run_unretained_scrub_idx'), to_regclass('session_profile_id_idx'))
         ORDER BY indexrelid::regclass::text",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        indexes,
        ["run_unretained_scrub_idx", "session_profile_id_idx"]
    );
    assert!(
        query_scalar::<_, bool>(
            "SELECT convalidated FROM pg_constraint
         WHERE conrelid = 'run'::regclass AND conname = 'run_retention_check'",
        )
        .fetch_one(&pool)
        .await?
    );

    for table in [
        "application",
        "session",
        "run",
        "run_event",
        "outbox",
        "provider_limit_scope",
        "provider_credential_limit",
        "provider_run_permit",
    ] {
        let table_exists: bool = query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM pg_catalog.pg_tables WHERE schemaname = 'public' AND tablename = $1
            )",
        )
        .bind(table)
        .fetch_one(&pool)
        .await?;
        assert!(table_exists, "missing table public.{table}");
    }

    Ok(())
}

#[tokio::test]
async fn migration_error_releases_the_session_advisory_lock() -> Result<(), Box<dyn Error>> {
    let url = env::var("TEST_DATABASE_URL").map_err(|_| "TEST_DATABASE_URL is required")?;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .map_err(|_| "test database connection failed")?;
    migrate(&pool).await?;
    raw_sql(
        "CREATE TEMP TABLE _sqlx_migrations (LIKE public._sqlx_migrations INCLUDING DEFAULTS);
         INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
         VALUES (1, 'test', false, ''::bytea, 0);",
    )
    .execute(&pool)
    .await?;

    let result = migrate(&pool).await;
    let locks: i64 = query_scalar(
        "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'",
    )
    .fetch_one(&pool)
    .await?;
    pool.close().await;
    assert!(matches!(
        result,
        Err(StoreError::Migrate(MigrateError::Dirty(1)))
    ));
    assert_eq!(locks, 0);
    Ok(())
}

#[tokio::test]
async fn capacity_migrations_preserve_preexisting_baseline_rows() -> Result<(), Box<dyn Error>> {
    let url = env::var("TEST_DATABASE_URL").map_err(|_| "TEST_DATABASE_URL is required")?;
    let pool = connect(&url)
        .await
        .map_err(|_| "test database connection failed")?;
    migrate(&pool).await?;
    let mut tx = pool.begin().await?;
    // Shadow the baseline tables with their shared database shapes. Roll back the isolated replay.
    raw_sql(
        "CREATE TEMP TABLE worker_registration (LIKE public.worker_registration INCLUDING DEFAULTS);
         CREATE TEMP TABLE provider_key (LIKE public.provider_key INCLUDING DEFAULTS INCLUDING INDEXES);
         CREATE TEMP TABLE subscription_account (LIKE public.subscription_account INCLUDING DEFAULTS INCLUDING INDEXES);
         CREATE TEMP TABLE run (LIKE public.run INCLUDING DEFAULTS INCLUDING INDEXES);
         CREATE TEMP TABLE attempt (LIKE public.attempt INCLUDING DEFAULTS);
         ALTER TABLE pg_temp.worker_registration DROP COLUMN admission_slots, DROP COLUMN admission_sampled_at;
         ALTER TABLE pg_temp.subscription_account DROP COLUMN provider;
         ALTER TABLE pg_temp.attempt DROP COLUMN provider_key_id, DROP COLUMN subscription_account_id;
         SET LOCAL search_path TO pg_temp, public;
         INSERT INTO worker_registration (instance_id, adapters, expires_at) VALUES (uuidv7(), '{}', now());
         INSERT INTO provider_key (name, provider, hint, updated_at, revoked_at)
         VALUES ('capacity-migration-fixture', 'openai', 'test', now(), now());
         INSERT INTO subscription_account (name) VALUES ('capacity-migration-fixture');
         INSERT INTO attempt (run_id, worker_id, fence) VALUES (uuidv7(), 'legacy-worker', 1);",
    )
    .execute(&mut *tx)
    .await?;
    raw_sql(include_str!("../migrations/0002_worker_admission.sql"))
        .execute(&mut *tx)
        .await?;
    raw_sql(include_str!("../migrations/0003_provider_capacity.sql"))
        .execute(&mut *tx)
        .await?;
    let backfilled: i64 = query_scalar(
        "SELECT count(*) FROM pg_temp.provider_credential_limit c
         JOIN pg_temp.provider_limit_scope s ON s.id = c.scope_id
         WHERE s.max_concurrent IS NULL AND c.shared_scope_id IS NULL",
    )
    .fetch_one(&mut *tx)
    .await?;
    assert_eq!(backfilled, 2);
    let valid: bool = query_scalar(
        "SELECT EXISTS (SELECT FROM pg_temp.attempt WHERE provider_key_id IS NULL AND subscription_account_id IS NULL)
            AND EXISTS (SELECT FROM pg_temp.worker_registration WHERE admission_slots IS NULL AND admission_sampled_at IS NULL)",
    )
    .fetch_one(&mut *tx)
    .await?;
    assert!(valid);
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn migration_0030_moves_default_off_apps_to_live_and_keeps_cached()
-> Result<(), Box<dyn Error>> {
    use sqlx::Acquire as _;

    let url = env::var("TEST_DATABASE_URL").map_err(|_| "TEST_DATABASE_URL is required")?;
    let pool = connect(&url)
        .await
        .map_err(|_| "test database connection failed")?;
    migrate(&pool).await?;
    let mut tx = pool.begin().await?;
    raw_sql(
        "CREATE TEMP TABLE application (LIKE public.application INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
         CREATE TEMP TABLE operator_model_call (LIKE public.operator_model_call INCLUDING DEFAULTS);
         ALTER TABLE pg_temp.application ALTER COLUMN max_web_search SET DEFAULT 'off';
         ALTER TABLE pg_temp.operator_model_call
             DROP COLUMN IF EXISTS web_search_requests,
             DROP COLUMN IF EXISTS web_search_cost_usd;
         SET LOCAL search_path TO pg_temp, public;
         INSERT INTO application (name) VALUES ('pre-0030-default-off');
         INSERT INTO application (name, max_web_search) VALUES ('pre-0030-cached', 'cached');
         INSERT INTO application (name, max_web_search) VALUES ('pre-0030-live', 'live');",
    )
    .execute(&mut *tx)
    .await?;
    raw_sql(include_str!(
        "../migrations/0030_web_search_default_live.sql"
    ))
    .execute(&mut *tx)
    .await?;

    let caps: Vec<(String, String)> =
        query_as("SELECT name, max_web_search FROM pg_temp.application ORDER BY name")
            .fetch_all(&mut *tx)
            .await?;
    assert_eq!(
        caps,
        [
            ("pre-0030-cached".to_owned(), "cached".to_owned()),
            ("pre-0030-default-off".to_owned(), "live".to_owned()),
            ("pre-0030-live".to_owned(), "live".to_owned()),
        ],
        "the old default moves to live; a deliberate cached cap stays"
    );

    let default_value: String = query_scalar(
        "INSERT INTO pg_temp.application (name) VALUES ('post-0030-default') RETURNING max_web_search",
    )
    .fetch_one(&mut *tx)
    .await?;
    assert_eq!(default_value, "live");

    raw_sql(
        "INSERT INTO pg_temp.operator_model_call (
             application_id, tenant_id, run_id, attempt_id, started_at,
             provider, model, credential_kind, web_search_requests, web_search_cost_usd
         ) VALUES (
             uuidv7(), 'tenant', uuidv7(), uuidv7(), now(),
             'openai', 'gpt-5', 'api_key', 2, 0.02
         )",
    )
    .execute(&mut *tx)
    .await?;

    for invalid_sql in [
        "INSERT INTO pg_temp.operator_model_call (
             application_id, tenant_id, run_id, attempt_id, started_at,
             provider, model, credential_kind, web_search_requests
         ) VALUES (
             uuidv7(), 'tenant', uuidv7(), uuidv7(), now(),
             'openai', 'gpt-5', 'api_key', -1
         )",
        "INSERT INTO pg_temp.operator_model_call (
             application_id, tenant_id, run_id, attempt_id, started_at,
             provider, model, credential_kind, web_search_cost_usd
         ) VALUES (
             uuidv7(), 'tenant', uuidv7(), uuidv7(), now(),
             'openai', 'gpt-5', 'api_key', -0.01
         )",
    ] {
        let mut savepoint = tx.begin().await?;
        let error = raw_sql(invalid_sql)
            .execute(&mut *savepoint)
            .await
            .unwrap_err();
        let db = error.as_database_error().unwrap();
        assert_eq!(db.code().as_deref(), Some("23514"));
        savepoint.rollback().await?;
    }

    tx.rollback().await?;
    Ok(())
}
