//! The `ledger_opt_in_` nextest override isolates these tests while they run.
//! The registration triggers outlive the transaction that enabled them.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

type TestResult = Result<(), Box<dyn std::error::Error>>;

async fn reset(pool: &sqlx::PgPool) -> TestResult {
    sqlx::query(
        "ALTER TABLE worker_registration DISABLE TRIGGER require_authority_worker,
                                         DISABLE TRIGGER require_ledger_worker",
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub(crate) fn run(test: impl Future<Output = TestResult>) -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let url = std::env::var("TEST_DATABASE_URL")?;
    let pool = runtime.block_on(patina_store::connect(&url))?;
    runtime.block_on(patina_store::migrate(&pool))?;
    runtime.block_on(reset(&pool))?;

    // Unwind the test first so its transaction locks are released before
    // ALTER TABLE. Keep cleanup independent of the fixture's connections.
    let outcome = catch_unwind(AssertUnwindSafe(|| runtime.block_on(test)));
    runtime.block_on(reset(&pool))?;
    outcome.unwrap_or_else(|panic| resume_unwind(panic))
}
