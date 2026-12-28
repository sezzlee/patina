use sqlx::{PgPool, query_scalar};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

pub async fn run(
    pool: PgPool,
    app: Uuid,
    // Public submission assigns the id inside its own transaction. In that
    // case the scenario owns a fresh application and guards all its roots.
    root: impl Into<Option<Uuid>>,
    scenario: impl Future<Output = TestResult>,
) -> TestResult {
    Box::pin(scenario).await?;
    let live: bool = query_scalar(
        "SELECT EXISTS (
            SELECT FROM execution_root
            WHERE application_id=$1 AND ($2::uuid IS NULL OR id=$2)
              AND (requires_nested_workflow OR requires_planning OR requires_workflow_user_catalog)
              AND state<>'closed'
        )",
    )
    .bind(app)
    .bind(root.into())
    .fetch_one(&pool)
    .await?;
    if live {
        return Err("test left a marked root live".into());
    }
    Ok(())
}
