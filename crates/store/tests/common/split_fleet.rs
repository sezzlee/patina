use sqlx::{PgPool, Postgres, Transaction, query};
use uuid::Uuid;

/// Other tests leave live roots in the shared database. Scope only the
/// registration triggers' receipt and root lookups to this fixture. The worker
/// row, advisory locks and admission path all remain shared.
pub async fn registration(
    pool: &PgPool,
    application: Uuid,
) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    for scoped in [
        "CREATE TEMP TABLE execution_split ON COMMIT DROP AS
         SELECT * FROM public.execution_split WHERE application_id=$1",
        "CREATE TEMP TABLE execution_root ON COMMIT DROP AS
         SELECT * FROM public.execution_root WHERE application_id=$1",
    ] {
        query(scoped).bind(application).execute(&mut *tx).await?;
    }
    Ok(tx)
}
