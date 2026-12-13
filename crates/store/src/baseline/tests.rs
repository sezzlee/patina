use std::{env, error::Error};

use uuid::Uuid;

use super::*;

#[tokio::test]
async fn prisma_baseline_adoption_records_only_a_valid_ledger() -> Result<(), Box<dyn Error>> {
    let url = env::var("TEST_DATABASE_URL").map_err(|_| "TEST_DATABASE_URL is required")?;
    let mut conn = PgConnection::connect(&url)
        .await
        .map_err(|_| "test database connection failed")?;
    let mut sandbox = conn.begin().await?;
    let schema = format!("baseline_{}", Uuid::now_v7().simple());
    let queue = format!("{schema}_queue");
    let result = exercise_adoption(&mut sandbox, &schema, &queue).await;
    sandbox.rollback().await?;
    result
}

async fn exercise_adoption(
    conn: &mut PgConnection,
    schema: &str,
    queue: &str,
) -> Result<(), Box<dyn Error>> {
    create_fixture(conn, schema, queue).await?;
    assert!(matches!(
        adopt_in_schema(conn, schema, queue).await,
        Err(BaselineError::MissingTable { .. })
    ));
    query(&format!("CREATE TABLE {schema}.session_file ()"))
        .execute(&mut *conn)
        .await?;
    assert!(matches!(
        adopt_in_schema(conn, schema, queue).await,
        Err(BaselineError::PrismaHistory)
    ));

    for entry in PRISMA_HISTORY.lines() {
        let (name, checksum) = entry.split_once(' ').ok_or("invalid baseline manifest")?;
        query(&format!(
            "INSERT INTO {schema}._prisma_migrations VALUES ($1, $2, now(), NULL)"
        ))
        .bind(name)
        .bind(checksum)
        .execute(&mut *conn)
        .await?;
    }
    let manifest = format!("{schema}._prisma_migrations");
    query(&format!("UPDATE {manifest} SET rolled_back_at = now()"))
        .execute(&mut *conn)
        .await?;
    assert!(matches!(
        adopt_in_schema(conn, schema, queue).await,
        Err(BaselineError::PrismaHistory)
    ));
    query(&format!("UPDATE {manifest} SET rolled_back_at = NULL"))
        .execute(&mut *conn)
        .await?;
    query(&format!(
        "INSERT INTO {manifest} VALUES ('unexpected', 'checksum', now(), NULL)"
    ))
    .execute(&mut *conn)
    .await?;
    assert!(matches!(
        adopt_in_schema(conn, schema, queue).await,
        Err(BaselineError::PrismaHistory)
    ));
    query(&format!(
        "DELETE FROM {manifest} WHERE migration_name = 'unexpected'"
    ))
    .execute(&mut *conn)
    .await?;
    assert!(matches!(
        adopt_in_schema(conn, schema, queue).await,
        Err(BaselineError::InvalidColumn(_))
    ));
    create_columns(conn, schema).await?;
    assert!(matches!(
        adopt_in_schema(conn, schema, queue).await,
        Err(BaselineError::MissingTrigger(_))
    ));
    create_triggers(conn, schema).await?;
    assert_eq!(
        adopt_in_schema(conn, schema, queue).await?,
        AdoptBaseline::Recorded
    );
    assert_eq!(
        adopt_in_schema(conn, schema, queue).await?,
        AdoptBaseline::AlreadyRecorded
    );
    let recorded: Vec<(i64, Vec<u8>)> = query_as(&format!(
        "SELECT version, checksum FROM {schema}._sqlx_migrations"
    ))
    .fetch_all(&mut *conn)
    .await?;
    let migration = MIGRATOR.iter().next().ok_or("missing baseline")?;
    assert_eq!(recorded, [(1, migration.checksum.to_vec())]);
    Ok(())
}

async fn create_fixture(
    conn: &mut PgConnection,
    schema: &str,
    queue: &str,
) -> Result<(), sqlx::Error> {
    for namespace in [schema, queue] {
        query(&format!("CREATE SCHEMA {namespace}"))
            .execute(&mut *conn)
            .await?;
    }
    for table in PUBLIC_TABLES
        .iter()
        .copied()
        .filter(|name| !matches!(*name, "_prisma_migrations" | "session_file"))
    {
        query(&format!("CREATE TABLE {schema}.{table} ()"))
            .execute(&mut *conn)
            .await?;
    }
    for table in QUEUE_TABLES {
        query(&format!("CREATE TABLE {queue}.\"{table}\" ()"))
            .execute(&mut *conn)
            .await?;
    }
    query(&format!(
        "CREATE TABLE {schema}._prisma_migrations (
            migration_name text, checksum text, finished_at timestamptz, rolled_back_at timestamptz
         )"
    ))
    .execute(conn)
    .await?;
    Ok(())
}

async fn create_columns(conn: &mut PgConnection, schema: &str) -> Result<(), sqlx::Error> {
    for entry in REQUIRED_COLUMNS {
        if let Some((table_column, data_type)) = entry.split_once(':')
            && let Some((table, column)) = table_column.split_once('.')
        {
            query(&format!(
                "ALTER TABLE {schema}.{table} ADD COLUMN {column} pg_catalog.{data_type}"
            ))
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}

async fn create_triggers(conn: &mut PgConnection, schema: &str) -> Result<(), sqlx::Error> {
    query(&format!(
        "CREATE FUNCTION {schema}.fixture_trigger() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$"
    ))
    .execute(&mut *conn)
    .await?;
    for identity in REQUIRED_TRIGGERS {
        if let Some((table, trigger)) = identity.split_once('.') {
            query(&format!(
                "CREATE TRIGGER {trigger} BEFORE INSERT ON {schema}.{table}
                 FOR EACH ROW EXECUTE FUNCTION {schema}.fixture_trigger()"
            ))
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}
