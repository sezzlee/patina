use patina_contracts::{ApplicationId, RunId};
use sqlx::{PgConnection, query, query_scalar};

use crate::StoreError;

pub(super) async fn status_changed(
    conn: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
    seq: i32,
    status: &str,
) -> Result<(), StoreError> {
    query(
        "INSERT INTO run_event (application_id, run_id, seq, type, payload)
         VALUES ($1, $2, $3, 'status.changed', jsonb_build_object('status', $4::text))",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(seq)
    .bind(status)
    .execute(conn)
    .await?;
    Ok(())
}

pub(crate) async fn wake(
    conn: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
) -> Result<(), StoreError> {
    let seq: i32 = query_scalar(
        "UPDATE run SET status = 'queued', last_event_seq = last_event_seq + 1,
                updated_at = clock_timestamp()
         WHERE (application_id, id) = ($1, $2) AND status = 'waiting_mcp_task'
         RETURNING last_event_seq",
    )
    .bind(app.0)
    .bind(run.0)
    .fetch_one(&mut *conn)
    .await?;
    query(
        "INSERT INTO outbox (run_id, topic, eligible_at)
         SELECT id, 'run.dispatch', now()
         FROM run WHERE (application_id, id) = ($1, $2)",
    )
    .bind(app.0)
    .bind(run.0)
    .execute(&mut *conn)
    .await?;
    status_changed(conn, app, run, seq, "queued").await
}
