use patina_contracts::{ApplicationId, RunId};
use sqlx::{PgConnection, PgPool, query, query_as};
use uuid::Uuid;

use super::ready;
use crate::StoreError;

pub(super) async fn expire_due(
    tx: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
    input: Option<Uuid>,
) -> Result<bool, StoreError> {
    let changed = query(
        "UPDATE run_input SET state='expired',resolution='expired'
         WHERE (application_id,run_id)=($1,$2) AND ($3::uuid IS NULL OR id=$3)
           AND state='open' AND expires_at<=clock_timestamp()",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(input)
    .execute(tx)
    .await?;
    Ok(changed.rows_affected() > 0)
}

pub async fn expire(pool: &PgPool, app: Option<ApplicationId>) -> Result<(), StoreError> {
    let due:Vec<(Uuid,Uuid)>=query_as("SELECT DISTINCT r.application_id,r.id FROM run_input i JOIN run r
         ON (r.application_id,r.id,r.wait_generation)=(i.application_id,i.run_id,i.wait_generation)
         WHERE ($1::uuid IS NULL OR r.application_id=$1) AND r.execution_node_id IS NOT NULL AND EXISTS (SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id) AND e.ledger_format=2)
           AND r.status='waiting_mcp_task' AND i.state='open' AND i.expires_at<=statement_timestamp()
         ORDER BY r.application_id,r.id LIMIT 100")
        .bind(app.map(|a|a.0)).fetch_all(pool).await?;
    for (app, id) in due {
        let mut tx = pool.begin().await?;
        let Some(guard) =
            crate::ledger::Guard::lock(&mut tx, ApplicationId(app), RunId(id)).await?
        else {
            continue;
        };
        guard.lock_split_runs(&mut tx).await?;
        crate::waits::parking::lock_input_workflow(&mut tx, ApplicationId(app), RunId(id)).await?;
        query("SELECT FROM run WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
            .bind(app)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        if expire_due(&mut tx, ApplicationId(app), RunId(id), None).await? {
            ready(&mut tx, ApplicationId(app), RunId(id)).await?;
            if guard.sync_wait(&mut tx, RunId(id), None).await? {
                tx.commit().await?;
            }
        }
    }
    Ok(())
}
