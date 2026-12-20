use sqlx::{PgPool, query};
use tokio::task::LocalSet;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

// Run the commit and everything after it in a local task. Joining drops the
// test's transactions before cleanup, including when an assertion unwinds.
pub async fn run(
    pool: PgPool,
    app: Uuid,
    root: Uuid,
    scenario: impl Future<Output = TestResult> + 'static,
) -> TestResult {
    let tasks = LocalSet::new();
    let result = tasks.run_until(tasks.spawn_local(scenario)).await;

    // Successful scenarios must prove normal ledger closure themselves. A
    // failed test can abandon a live lease or an unsettled provider receipt,
    // so draining alone cannot guarantee that the fleet gate is released.
    let closed = query(
        "UPDATE execution_root SET state='closed',closed_at=clock_timestamp(),
                running_since=NULL,human_since=NULL
         WHERE (application_id,id)=($1,$2) AND requires_nested_workflow AND state<>'closed'",
    )
    .bind(app)
    .bind(root)
    .execute(&pool)
    .await?;

    match result {
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(error.into()),
        Ok(Err(error)) => Err(error),
        Ok(Ok(())) if closed.rows_affected() != 0 => Err("test left a marked root live".into()),
        Ok(Ok(())) => Ok(()),
    }
}
