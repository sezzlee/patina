use sqlx::PgConnection;
use uuid::Uuid;

use crate::run::fence::RunFence;

pub const BOX_PREPARE_TIMEOUT_MS: u32 = 150_000;
const BOX_RESERVATION_MS: u32 = BOX_PREPARE_TIMEOUT_MS + 10_000;

pub(crate) async fn reserve_box_preparation(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Uuid, crate::StoreError> {
    let preparation_id = Uuid::now_v7();
    sqlx::query(
        "UPDATE run SET box_preparation_id = $4,
             box_preparation_expires_at = clock_timestamp() + $5 * interval '1 ms'
         WHERE application_id = $1 AND id = $2 AND fence = $3 - 1 AND (status = 'queued' OR (status = 'waiting_mcp_task' AND box_wait_tool_call_id IS NOT NULL))",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(preparation_id)
    .bind(i64::from(BOX_RESERVATION_MS))
    .execute(tx)
    .await?;
    Ok(preparation_id)
}
