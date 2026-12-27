use std::{env, error::Error};

use patina_store::{StoreError, connect, migrate};
use sqlx::{
    AssertSqlSafe, Connection as _, PgConnection,
    migrate::{Migrate as _, MigrateError},
    postgres::{PgConnectOptions, PgPoolOptions},
    query, query_as, query_scalar, raw_sql,
};
use uuid::Uuid;

#[tokio::test]
async fn applies_migrations_to_postgres() -> Result<(), Box<dyn Error>> {
    let url = env::var("TEST_DATABASE_URL")
        .map_err(|_| "set TEST_DATABASE_URL to run the PostgreSQL integration test")?;
    let pool = connect(&url)
        .await
        .map_err(|_| "could not connect to PostgreSQL using TEST_DATABASE_URL")?;

    tokio::try_join!(migrate(&pool), migrate(&pool))?;

    // The run lock must be released before the worker trigger takes its lock.
    let separate_transactions: bool = query_scalar(
        "SELECT r.xmin <> w.xmin FROM pg_trigger r, pg_trigger w
         WHERE r.tgrelid='run'::regclass AND r.tgname='protect_user_catalog_digest'
           AND w.tgrelid='worker_registration'::regclass AND w.tgname='require_user_catalog_worker'",
    ).fetch_one(&pool).await?;
    assert!(separate_transactions);

    let applied: Vec<i64> = query_scalar(
        "SELECT version FROM _sqlx_migrations WHERE version BETWEEN 1 AND 3 AND success ORDER BY version",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(applied, [1, 2, 3]);
    assert!(
        query_scalar::<_, bool>(
            "SELECT indisvalid FROM pg_index WHERE indexrelid = 'session_profile_id_idx'::regclass",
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
        "workflow_user_gateway_catalog",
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
async fn contract_migration_interrupts_retired_states_and_converts_failure_codes()
-> Result<(), Box<dyn Error>> {
    let options: PgConnectOptions = env::var("TEST_DATABASE_URL")?.parse()?;
    let mut admin = PgConnection::connect_with(&options).await?;
    let database = format!("patina_upgrade_{}", Uuid::now_v7().simple());
    query(AssertSqlSafe(format!("CREATE DATABASE {database}")))
        .execute(&mut admin)
        .await?;
    let result = upgrade_legacy_runs(options.database(&database)).await;
    query(AssertSqlSafe(format!("DROP DATABASE {database}")))
        .execute(&mut admin)
        .await?;
    assert_eq!(
        result?,
        [
            ("adapter_crashed".into(), "interrupted".into()),
            ("output_schema_mismatch".into(), "provider_error".into()),
            ("recovering".into(), "interrupted".into()),
            ("sandbox_start_failed".into(), "internal".into()),
            ("waiting_approval".into(), "interrupted".into()),
        ]
    );
    Ok(())
}

async fn upgrade_legacy_runs(
    options: PgConnectOptions,
) -> Result<Vec<(String, String)>, Box<dyn Error>> {
    let mut connection = PgConnection::connect_with(&options).await?;
    let migrations = sqlx::migrate!();
    let table = migrations.table_name.as_ref();
    connection.ensure_migrations_table(table).await?;
    for migration in migrations.iter().take_while(|m| m.version <= 74) {
        connection.apply(table, migration).await?;
    }
    raw_sql(
        "CREATE TABLE _prisma_migrations (id text);
         INSERT INTO application (name,max_native_tools) VALUES ('upgrade','read-only-shell');
         INSERT INTO profile (id, display_name) VALUES ('upgrade', 'Upgrade');
         INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter, capabilities,
             settings, credential_ref, deadline_ms, max_output_tokens)
         VALUES ('upgrade', 1, 'agent', 'patina', '{}', '{}', 'test', 1000, 10),
                ('upgrade', 2, 'agent', 'patina', '{}', '{\"sandboxMode\":\"always\"}', 'test', 1000, 10),
                ('upgrade', 3, 'agent', 'patina', '{}', '{\"sandboxMode\":\"off\"}', 'test', 1000, 10);
         INSERT INTO workflow (application_id, tenant_id, actor_id, accepted_key, digest, request,
             max_invocations, max_parallel, max_attempts, deadline_at, due_at, rust_owned)
         SELECT id, 'tenant', 'actor', 'key', sha256('old'),
             '{\"policy\":{\"identity\":\"old\"},\"definition\":{\"root\":{\"kind\":\"sequence\",\"steps\":[
                 {\"kind\":\"agent\",\"limits\":{\"maxSteps\":2,\"maxOutputTokens\":10},
                  \"outputSchema\":{\"limits\":{\"maxSteps\":3}}}]}}}',
             1, 1, 1, now() + interval '1 hour', now(), true FROM application;
         INSERT INTO session (application_id, tenant_id, actor_id, profile_id, profile_revision, execution_policy)
         SELECT id, 'tenant', actor, 'upgrade', 1, '{\"version\":1,\"identity\":\"old\"}' FROM application CROSS JOIN
             unnest(ARRAY['waiting_approval','recovering','output_schema_mismatch',
                          'sandbox_start_failed','adapter_crashed']) actor;
         INSERT INTO run (application_id, session_id, idempotency_key, request_digest, limit_aware_digest,
             input, deadline_ms, max_output_tokens, status, lease_owner, lease_expires_at,
             failure_code, failure_message, finished_at, last_event_seq)
         SELECT application_id, id, actor_id, 'old', sha256(actor_id::bytea), '[]', 1000, 10,
             CASE WHEN active THEN actor_id::run_status ELSE 'failed' END,
             CASE WHEN active THEN 'worker' END, CASE WHEN active THEN now() END,
             CASE WHEN NOT active THEN actor_id END, CASE WHEN NOT active THEN 'failure' END,
             CASE WHEN NOT active THEN now() END, 1
         FROM (SELECT *, actor_id IN ('waiting_approval','recovering') AS active FROM session) fixture;
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, 1, 'run.failed',
             jsonb_build_object('failure', jsonb_build_object('code', failure_code, 'message', failure_message))
         FROM run WHERE status = 'failed';
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT application_id, id, 1, 'status.changed', jsonb_build_object('status', status)
         FROM run WHERE status IN ('waiting_approval', 'recovering');",
    )
    .execute(&mut connection)
    .await?;
    let contract = migrations
        .iter()
        .find(|migration| migration.version == 75)
        .ok_or("missing migration 0075")?;
    connection.apply(&migrations.table_name, contract).await?;
    for migration in migrations.iter().filter(|m| (76..=77).contains(&m.version)) {
        connection.apply(&migrations.table_name, migration).await?;
    }
    // A crash after the concurrent DDL leaves the database at ledger version 77.
    query(include_str!("../migrations/0078_input_operation_index.sql"))
        .execute(&mut connection)
        .await?;
    verify_activation(&mut connection, options).await?;
    let modes: Vec<String> = query_scalar("SELECT settings->>'sandboxMode' FROM profile_revision WHERE profile_id='upgrade' ORDER BY revision")
        .fetch_all(&mut connection).await?;
    assert_eq!(modes, ["on_demand", "always", "off"]);
    let upgraded: (bool, String) = query_as(
        "SELECT gateway_owns_writes,max_native_tools FROM application WHERE name='upgrade'",
    )
    .fetch_one(&mut connection)
    .await?;
    assert_eq!(upgraded, (true, "full".into()));
    let rows = query_as(
        "SELECT r.idempotency_key, r.failure_code FROM run r JOIN run_event e
         ON (e.application_id, e.run_id, e.seq) = (r.application_id, r.id, r.last_event_seq)
         JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         JOIN workflow w ON w.application_id = r.application_id
         WHERE r.status = 'failed' AND r.finished_at IS NOT NULL AND r.lease_owner IS NULL
           AND s.execution_policy = '{\"version\":1}' AND NOT w.request->'policy' ? 'identity'
           AND w.request #> '{definition,root,steps,0,limits}' = '{\"maxOutputTokens\":10}'
           AND w.request #>> '{definition,root,steps,0,outputSchema,limits,maxSteps}' = '3'
           AND r.lease_expires_at IS NULL AND r.failure_message IS NOT NULL
           AND e.type = 'run.failed' AND e.payload #>> '{failure,code}' = r.failure_code
           AND (r.idempotency_key NOT IN ('waiting_approval', 'recovering') OR EXISTS (
               SELECT FROM run_event history
               WHERE (history.application_id, history.run_id, history.seq) = (r.application_id, r.id, 1)
                 AND history.type = 'status.changed' AND history.payload->>'status' = 'running'))
           AND r.request_digest = sha256(r.idempotency_key::bytea)
         ORDER BY r.idempotency_key",
    )
    .fetch_all(&mut connection)
    .await?;
    connection.close().await?;
    Ok(rows)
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

#[tokio::test]
async fn pending_concurrent_index_recovers_both_crash_windows() -> Result<(), Box<dyn Error>> {
    let mut conn = PgConnection::connect(&env::var("TEST_DATABASE_URL")?).await?;
    let schema = format!("restart_{}", Uuid::now_v7().simple());
    raw_sql(AssertSqlSafe(format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema},pg_catalog;
        CREATE TABLE gateway_operation(application_id uuid,run_id uuid,input_id uuid);"
    )))
    .execute(&mut conn)
    .await?;
    let result = restart_index(&mut conn).await;
    query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&mut conn)
        .await?;
    result
}

async fn restart_index(conn: &mut PgConnection) -> Result<(), Box<dyn Error>> {
    let migrations = sqlx::migrate!();
    conn.ensure_migrations_table(&migrations.table_name).await?;
    for m in migrations.iter().filter(|m| m.version != 78) {
        query("INSERT INTO _sqlx_migrations(version,description,success,checksum,execution_time) VALUES($1,$2,true,$3,0)")
            .bind(m.version).bind(m.description.as_ref()).bind(m.checksum.as_ref()).execute(&mut *conn).await?;
    }
    let ddl = include_str!("../migrations/0078_input_operation_index.sql");
    for invalid in [false, true] {
        if invalid {
            raw_sql(
                "DELETE FROM _sqlx_migrations WHERE version=78; DROP INDEX gateway_input_operation;
                INSERT INTO gateway_operation VALUES(uuidv7(),uuidv7(),uuidv7());
                INSERT INTO gateway_operation SELECT * FROM gateway_operation;",
            )
            .execute(&mut *conn)
            .await?;
            let Err(err) = query(ddl).execute(&mut *conn).await else {
                return Err("duplicates must interrupt the unique build".into());
            };
            assert_eq!(
                err.as_database_error()
                    .and_then(sqlx::error::DatabaseError::code)
                    .as_deref(),
                Some("23505")
            );
            query("DELETE FROM gateway_operation")
                .execute(&mut *conn)
                .await?;
        } else {
            query(ddl).execute(&mut *conn).await?;
        }
        for _ in 0..2 {
            patina_store::migrate_connection(conn).await?;
        }
        let valid: bool = query_scalar("SELECT indisvalid AND indisunique AND EXISTS(SELECT FROM _sqlx_migrations WHERE version=78 AND success)
            FROM pg_index WHERE indexrelid='gateway_input_operation'::regclass").fetch_one(&mut *conn).await?;
        assert!(valid);
    }
    raw_sql(
        "DELETE FROM _sqlx_migrations WHERE version=78; DROP INDEX gateway_input_operation;
        CREATE INDEX gateway_input_operation ON gateway_operation(run_id)",
    )
    .execute(&mut *conn)
    .await?;
    assert!(patina_store::migrate_connection(conn).await.is_err());
    Ok(())
}

async fn verify_activation(
    connection: &mut PgConnection,
    options: PgConnectOptions,
) -> Result<(), Box<dyn Error>> {
    let Err(blocked) = patina_store::migrate_connection(connection).await else {
        return Err("missing root defaults should block activation".into());
    };
    assert!(blocked.to_string().contains("rootDefaults"), "{blocked}");
    assert_eq!(
        query_scalar::<_, i64>("SELECT max(version) FROM _sqlx_migrations")
            .fetch_one(&mut *connection)
            .await?,
        150
    );
    assert!(patina_store::catalog::workers_compatible(connection).await?);
    query(
        "INSERT INTO worker_registration(instance_id,worker_id,adapters,slots,registered_at,expires_at)
           VALUES (uuidv7(),'old','{\"patina\":{}}',1,now()-interval '2 minutes',now()+interval '1 minute')",
    )
    .execute(&mut *connection)
    .await?;
    assert!(!patina_store::catalog::workers_compatible(connection).await?);
    // expires_at rounds to milliseconds, so writing now() can leave the worker live.
    query("UPDATE worker_registration SET expires_at=registered_at+interval '1 minute' WHERE worker_id='old'")
        .execute(&mut *connection)
        .await?;
    assert!(patina_store::catalog::workers_compatible(connection).await?);
    let pool = PgPoolOptions::new().connect_with(options).await?;
    patina_store::execution::WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    }
    .heartbeat(&pool, 60000)
    .await?;
    pool.close().await;
    raw_sql("INSERT INTO application(name) VALUES('second');
        UPDATE application SET root_service_limit=1000,service_input_token_rate=1,service_output_token_rate=2,
         root_execution_limit_us=1000000,root_wall_limit_us=2000000,root_max_depth=3,root_max_parallel=1,root_max_model_attempts=10,root_max_model_turns=10 WHERE name='upgrade'").execute(&mut *connection).await?;
    assert!(patina_store::migrate_connection(connection).await.is_err());
    assert_eq!(
        query_scalar::<_, i64>(
            "SELECT count(*) FROM application WHERE execution_policy_version='root-ledger-v2'"
        )
        .fetch_one(&mut *connection)
        .await?,
        0
    );
    query("UPDATE application SET root_service_limit=2000,service_input_token_rate=1,service_output_token_rate=2,
         root_execution_limit_us=1000000,root_wall_limit_us=2000000,root_max_depth=3,root_max_parallel=1,root_max_model_attempts=10,root_max_model_turns=10 WHERE name='second'").execute(&mut *connection).await?;
    let Err(blocked) = patina_store::migrate_connection(connection).await else {
        return Err("unfinished workflow passed the cutover".into());
    };
    assert!(
        blocked
            .to_string()
            .contains("0181 blocked by unfinished workflows"),
        "{blocked}"
    );
    query("UPDATE workflow SET status='cancelled',finished_at=now(),due_at=NULL WHERE status='running'").execute(&mut *connection).await?;
    sqlx::migrate!()
        .run_direct(Some(193), connection, false)
        .await?;
    let before: (Uuid, Vec<u8>, serde_json::Value) = query_as(
        "SELECT id,digest,request FROM workflow WHERE accepted_key='key' AND status='cancelled'",
    )
    .fetch_one(&mut *connection)
    .await?;
    patina_store::migrate_connection(connection).await?;
    let retained: (Uuid, Vec<u8>, serde_json::Value) = query_as(
        "SELECT id,digest,request FROM workflow WHERE accepted_key='key' AND status='cancelled'
         AND user_catalog_digest IS NULL AND user_catalog_agent_rights IS NULL",
    )
    .fetch_one(&mut *connection)
    .await?;
    assert_eq!(retained, before);
    assert!(query_scalar::<_,bool>(
        "SELECT worker_supports_user_catalog(adapters) AND NOT worker_supports_workflow_user_catalog(adapters)
         FROM worker_registration WHERE worker_id<>'old'"
    ).fetch_one(&mut *connection).await?);
    patina_store::migrate_connection(connection).await?;
    assert_eq!(
        query_scalar::<_, i64>(
            "SELECT count(*) FROM application WHERE execution_policy_version='root-ledger-v2'"
        )
        .fetch_one(&mut *connection)
        .await?,
        2
    );
    assert!(query_scalar::<_,bool>("SELECT bool_and(execution_policy_version='legacy-v1') FROM (SELECT execution_policy_version FROM run UNION ALL SELECT execution_policy_version FROM workflow) pins").fetch_one(&mut *connection).await?);
    Ok(())
}

#[tokio::test]
async fn cutover_rejects_unfinished_runs_and_roots_but_preserves_finished_pins()
-> Result<(), Box<dyn Error>> {
    let url = env::var("TEST_DATABASE_URL").map_err(|_| "TEST_DATABASE_URL is required")?;
    let mut conn = PgConnection::connect(&url)
        .await
        .map_err(|_| "test database connection failed")?;
    // Exercise the migration's actual cutover in isolation, without replacing public functions.
    let (sql, _) = include_str!("../migrations/0181_single_execution_policy.sql")
        .split_once("-- The previous API")
        .ok_or("cutover section missing")?;
    raw_sql(
        "CREATE TEMP TABLE application AS SELECT 'previous'::text AS execution_policy_version;
        CREATE TEMP TABLE run AS SELECT 1 AS application_id,1 AS execution_root_id,
           'needs_attention'::text AS status,'previous'::text AS execution_policy_version;
        CREATE TEMP TABLE workflow (LIKE run);
        CREATE TEMP TABLE execution_root AS SELECT 1 AS application_id,1 AS id,
           'draining'::text AS state,1 AS ledger_format,'root-ledger-v2'::text AS policy_version;",
    )
    .execute(&mut conn)
    .await?;
    for (expected, change) in [
        ("unfinished runs", "UPDATE run SET status='failed'"),
        (
            "unclosed execution roots",
            "UPDATE execution_root SET state='closed'",
        ),
    ] {
        let mut tx = conn.begin().await?;
        let Err(error) = raw_sql(sql).execute(&mut *tx).await else {
            return Err("cutover allowed unfinished work".into());
        };
        assert!(error.to_string().contains(expected), "{error}");
        tx.rollback().await?;
        query(change).execute(&mut conn).await?;
    }
    let mut tx = conn.begin().await?;
    raw_sql(sql).execute(&mut *tx).await?;
    assert!(query_scalar::<_,bool>("SELECT a.execution_policy_version='root-ledger-v2' AND r.execution_policy_version='previous' FROM application a CROSS JOIN run r")
        .fetch_one(&mut *tx).await?);
    tx.commit().await?;
    Ok(())
}
