use sqlx::{PgPool, Postgres, Transaction, query};
use uuid::Uuid;

/// Other tests leave live roots in the shared database. Scope only the
/// registration trigger's receipt lookup to this fixture. The worker row,
/// roots, advisory locks and admission path all remain shared.
pub async fn registration(
    pool: &PgPool,
    application: Uuid,
) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    query(
        "CREATE TEMP TABLE execution_split ON COMMIT DROP AS
         SELECT * FROM public.execution_split WHERE application_id=$1",
    )
    .bind(application)
    .execute(&mut *tx)
    .await?;
    Ok(tx)
}
