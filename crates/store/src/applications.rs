use patina_contracts::ApplicationId;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, query_scalar};
use uuid::Uuid;

use crate::StoreError;

pub async fn application_exists(pool: &PgPool, app: ApplicationId) -> Result<bool, StoreError> {
    Ok(
        query_scalar("SELECT EXISTS (SELECT FROM application WHERE id = $1)")
            .bind(app.0)
            .fetch_one(pool)
            .await?,
    )
}

pub async fn has_monthly_budget(pool: &PgPool, app: ApplicationId) -> Result<bool, StoreError> {
    Ok(
        query_scalar("SELECT monthly_budget_usd IS NOT NULL FROM application WHERE id=$1")
            .bind(app.0)
            .fetch_one(pool)
            .await?,
    )
}

pub async fn find_application_id_by_api_key(
    pool: &PgPool,
    key: &str,
) -> Result<Option<ApplicationId>, StoreError> {
    let hash = hash_api_key(key);
    let application_id = query_scalar::<_, Uuid>(
        "SELECT application_id FROM api_key WHERE hash = $1::bytea AND revoked_at IS NULL",
    )
    .bind(&hash[..])
    .fetch_optional(pool)
    .await?;
    Ok(application_id.map(ApplicationId))
}

pub(crate) fn hash_api_key(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}
