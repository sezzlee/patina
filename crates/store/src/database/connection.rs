use sqlx::{Executor, PgConnection, PgPool, Row, postgres::PgPoolOptions};

use crate::StoreError;

pub async fn connect(url: &str) -> Result<PgPool, StoreError> {
    PgPoolOptions::new()
        .after_release(|conn, _| Box::pin(outside_transaction(conn)))
        .connect(url)
        .await
        .map_err(StoreError::Connect)
}

// sqlx 0.8 counts a transaction only after BEGIN has been answered. A future
// dropped while waiting for that answer (an HTTP client disconnecting during
// `pool.begin()`, say) therefore queues no ROLLBACK, and the connection returns
// to the pool inside the transaction: the next borrower's BEGIN is ignored and
// its writes fail in a read-only snapshot. The server is asked directly instead:
// within an open transaction a new statement starts later than the transaction.
// It must be one simple-protocol message: a prepared statement's Bind and
// Execute restamp the statement after its Parse began the implicit transaction,
// so the comparison would fail on idle connections too and discard them.
async fn outside_transaction(conn: &mut PgConnection) -> Result<bool, sqlx::Error> {
    conn.fetch_one("SELECT statement_timestamp() = transaction_timestamp()")
        .await?
        .try_get(0)
}
