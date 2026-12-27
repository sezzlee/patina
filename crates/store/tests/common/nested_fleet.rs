use sqlx::{PgPool, query};
use tokio::task::LocalSet;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

// Run the commit and everything after it in a local task. Joining drops the
// test's transactions before cleanup, including when an assertion unwinds.
pub async fn run(
    pool: PgPool,
    app: Uuid,
    // Public submission assigns the id inside its own transaction. In that
    // case the scenario owns a fresh application and guards all its roots.
    root: impl Into<Option<Uuid>>,
    scenario: impl Future<Output = TestResult> + 'static,
) -> TestResult {
    run_with_workers(pool, app, root, &[], Box::pin(scenario)).await
}

pub async fn run_with_workers(
    pool: PgPool,
    app: Uuid,
    root: impl Into<Option<Uuid>>,
    workers: &[Uuid],
    scenario: impl Future<Output = TestResult> + 'static,
) -> TestResult {
    let tasks = LocalSet::new();
    let result = tasks.run_until(tasks.spawn_local(scenario)).await;

    if !workers.is_empty() {
        query("UPDATE worker_registration SET expires_at=statement_timestamp() WHERE instance_id=ANY($1)")
            .bind(workers).execute(&pool).await?;
    }
    // Successful scenarios must prove normal ledger closure themselves. A
    // failed test can abandon a live lease or an unsettled provider receipt,
    // so draining alone cannot guarantee that the fleet gate is released.
    let closed = query(
        "UPDATE execution_root SET state='closed',closed_at=clock_timestamp(),
                running_since=NULL,human_since=NULL
         WHERE application_id=$1 AND ($2::uuid IS NULL OR id=$2) AND (requires_nested_workflow OR requires_planning OR requires_workflow_user_catalog) AND state<>'closed'",
    )
    .bind(app)
    .bind(root.into())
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
