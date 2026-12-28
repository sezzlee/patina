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
