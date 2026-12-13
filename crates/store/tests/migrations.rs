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

const WORK_FIXTURE_SQL: &str = "CREATE TEMP TABLE work_fixture ON COMMIT DROP AS
         SELECT uuidv7() AS app, uuidv7() AS other_app, uuidv7() AS work,
                uuidv7() AS sess, uuidv7() AS other_sess, uuidv7() AS child,
                'work-fixture-' || uuidv7()::text AS profile;
         INSERT INTO application (id, name)
         SELECT app, app::text FROM work_fixture UNION ALL
         SELECT other_app, other_app::text FROM work_fixture;
         INSERT INTO profile (id, display_name) SELECT profile, profile FROM work_fixture;
         INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter, capabilities,
                                       settings, deadline_ms, max_output_tokens)
         SELECT profile, 1, 'agent', 'patina', '{}', '{}', 1000, 128 FROM work_fixture;
         INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling,
                                        max_attempt_charge, input_token_rate, output_token_rate,
                                        declared_provider_overshoot, revoked)
         SELECT app, 'tenant', 1, 1000, 100, 1, 1, 0, false FROM work_fixture;
         INSERT INTO credit_budget (application_id, tenant_id, period_start, allocation_revision, ceiling)
         SELECT app, 'tenant', credit_period_start(), 1, 1000 FROM work_fixture;
         INSERT INTO work (id, application_id, tenant_id, actor_id, accepted_key, digest,
                           controller, version, wait, active_segment, deadline_at, expires_at, due_at)
         SELECT work, app, 'tenant', 'actor', 'submission', decode(repeat('01', 32), 'hex'),
                'controller', 2, '{\"kind\":\"ready\"}', 1, now() + interval '1 hour',
                now() + interval '7 days', now()
         FROM work_fixture;
         INSERT INTO work_credit_reservation (application_id, work_id, tenant_id, period_start,
                                               allocation_revision, max_charge)
         SELECT app, work, 'tenant', credit_period_start(), 1, 100 FROM work_fixture;
         INSERT INTO work_credit_entry (application_id, work_id, cap_delta)
         SELECT app, work, 300 FROM work_fixture;
         INSERT INTO session (id, application_id, tenant_id, actor_id, profile_id, profile_revision, work_id)
         SELECT sess, app, 'tenant', 'actor', profile, 1, work FROM work_fixture UNION ALL
         SELECT other_sess, other_app, 'tenant', 'actor', profile, 1, NULL FROM work_fixture;
         INSERT INTO run (id, application_id, session_id, idempotency_key, request_digest, input,
                          deadline_ms, max_output_tokens, work_id, status, last_event_seq, finished_at, result)
         SELECT child, app, sess, 'child', decode(repeat('02', 32), 'hex'),
                '{\"kind\":\"text\",\"text\":\"Hello\"}', 1000, 128, work, 'succeeded', 1, now(),
                '{\"kind\":\"text\",\"text\":\"Hi\"}'
         FROM work_fixture;
         INSERT INTO work_segment (application_id, work_id, number, accepted_version, run_id,
                                   session_id, mode, cursor, terminal_status, native_evidence)
         SELECT app, work, 1, 1, child, sess, 'fresh', 1, 'succeeded', '{\"legacy\":true}'
         FROM work_fixture;
         INSERT INTO credit_reservation (application_id, tenant_id, run_id, period_start,
                                         allocation_revision, session_id, actor_id, max_charge, work_id)
         SELECT app, 'tenant', child, credit_period_start(), 1, sess, 'actor', 100, work
         FROM work_fixture;
         INSERT INTO credit_entry (application_id, tenant_id, run_id, revision, kind, held_delta, committed_delta)
         SELECT app, 'tenant', child, 1, 'reserve', 100, 0 FROM work_fixture;
         INSERT INTO work_checkpoint (application_id, work_id, version, run_id, cursor,
                                      manifest, native_evidence, expires_at)
         SELECT app, work, 2, child, 1, '{\"productCheckpoint\":\"checkpoint\",\"effectDisposition\":\"none\"}',
                '{\"legacy\":true}', now() + interval '7 days' FROM work_fixture;
         INSERT INTO work_command (application_id, work_id, kind, key, digest, accepted_version, actor_id)
         SELECT app, work, 'directive', 'command', decode(repeat('03', 32), 'hex'), 2, 'actor'
         FROM work_fixture;
         INSERT INTO work_tenant_deletion (application_id, tenant_id)
         SELECT other_app, 'other-tenant' FROM work_fixture;
         SET CONSTRAINTS ALL IMMEDIATE;";

#[tokio::test]
async fn work_baseline_enforces_scoped_child_evidence() -> Result<(), Box<dyn Error>> {
    let url = env::var("TEST_DATABASE_URL").map_err(|_| "TEST_DATABASE_URL is required")?;
    let pool = connect(&url)
        .await
        .map_err(|_| "test database connection failed")?;
    migrate(&pool).await?;
    let mut tx = pool.begin().await?;
    raw_sql(WORK_FIXTURE_SQL).execute(&mut *tx).await?;

    let parent: patina_store::works::WorkCreditReservationRow = sqlx::query_as(
        "SELECT p.* FROM work_credit_reservation p
         JOIN work_fixture f ON (p.application_id, p.work_id) = (f.app, f.work)",
    )
    .fetch_one(&mut *tx)
    .await?;
    assert_eq!(
        (parent.cap, parent.liability, parent.closed),
        (300, 100, false)
    );

    for (statement, state, constraint) in [
        (
            "INSERT INTO work_segment (application_id, work_id, number, accepted_version, run_id, session_id, mode)
             SELECT other_app, work, 2, 2, uuidv7(), other_sess, 'fresh' FROM work_fixture",
            "23503",
            Some("work_segment_application_id_work_id_fkey"),
        ),
        (
            "INSERT INTO work_checkpoint (application_id, work_id, version, run_id, cursor, manifest, expires_at)
             SELECT other_app, work, 2, child, 1, '{}', now() FROM work_fixture",
            "23503",
            Some("work_checkpoint_application_id_work_id_fkey"),
        ),
        (
            "UPDATE session s SET work_id = f.work FROM work_fixture f
             WHERE (s.application_id, s.id) = (f.other_app, f.other_sess);
             INSERT INTO run (application_id, session_id, idempotency_key, request_digest, input,
                              deadline_ms, max_output_tokens, work_id)
             SELECT other_app, other_sess, 'foreign-work', decode(repeat('04', 32), 'hex'),
                    '{}', 1000, 128, work FROM work_fixture",
            "23514",
            None,
        ),
        (
            "UPDATE work_checkpoint c SET manifest = '{}' FROM work_fixture f
             WHERE (c.application_id, c.work_id) = (f.app, f.work)",
            "23514",
            None,
        ),
    ] {
        use sqlx::Acquire as _;
        let mut savepoint = tx.begin().await?;
        let error = raw_sql(statement).execute(&mut *savepoint).await.unwrap_err();
        let db = error.as_database_error().unwrap();
        assert_eq!(db.code().as_deref(), Some(state));
        if let Some(constraint) = constraint {
            assert_eq!(db.constraint(), Some(constraint));
        }
        savepoint.rollback().await?;
    }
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
