use std::time::Duration;

use sqlx::query;

use crate::common::{Fixture, TestResult, test_pool};

/// A future dropped while `pool.begin()` waits for the server leaves the
/// connection inside a transaction sqlx does not know about. A raw `BEGIN`
/// reproduces that state; the next borrower must still get a writable
/// transaction instead of the stale read-only one.
#[tokio::test]
async fn a_connection_left_inside_a_transaction_never_returns_to_the_pool() -> TestResult {
    let pool = test_pool().await?;
    let mut conn = pool.acquire().await?;
    query("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *conn)
        .await?;
    drop(conn);

    // Release finishes on a background task; wait until nothing is checked out.
    for _ in 0..100 {
        if usize::try_from(pool.size())? == pool.num_idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Holding every pooled connection at once makes sure the one released
    // above is among them, if the pool kept it.
    let mut transactions = Vec::new();
    for _ in 0..pool.size().max(1) {
        transactions.push(pool.begin().await?);
    }
    for tx in &mut transactions {
        query("SELECT 1 FROM application LIMIT 1 FOR SHARE")
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

/// The release check runs on every connection. If it misread an idle
/// connection as one inside a transaction, the pool would reconnect on every
/// borrow and every query would pay for a new session.
#[tokio::test]
async fn an_idle_connection_is_reused_after_release() -> TestResult {
    let pool = test_pool().await?;
    let mut backends = std::collections::HashSet::new();
    for _ in 0..200 {
        let mut conn = pool.acquire().await?;
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *conn)
            .await?;
        backends.insert(pid);
        drop(conn);
        for _ in 0..100 {
            if usize::try_from(pool.size())? == pool.num_idle() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    assert_eq!(
        backends.len(),
        1,
        "the pool reconnected after an idle release"
    );
    Ok(())
}

#[tokio::test]
async fn application_reads_survive_a_changed_table_on_a_used_connection() -> TestResult {
    use patina_store::admin::applications::{
        ApplicationDetail, find_application_detail, list_applications,
    };

    let fixture = Fixture::new(1, None).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(patina_store::test_database::url().await?)
        .await?;
    query("CREATE TEMP TABLE application AS SELECT * FROM public.application WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&pool)
        .await?;
    for change in [
        "SELECT 1",
        "ALTER TABLE pg_temp.application ADD COLUMN added_later int",
    ] {
        sqlx::raw_sql(change).execute(&pool).await?;
        assert_eq!(list_applications(&pool).await?.len(), 1);
        assert!(matches!(
            find_application_detail(&pool, fixture.id).await?,
            ApplicationDetail::Found { .. }
        ));
    }
    Ok(())
}
