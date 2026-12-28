use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, ProfileId, RunId, SessionId};
use sqlx::{FromRow, PgConnection, query_as};
use uuid::Uuid;

use crate::StoreError;

#[derive(Debug, FromRow)]
pub struct SubmissionReceipt {
    #[sqlx(try_from = "Uuid")]
    pub application_id: ApplicationId,
    #[sqlx(try_from = "Uuid")]
    pub session_id: SessionId,
    pub idempotency_key: String,
    #[sqlx(try_from = "Uuid")]
    pub run_id: RunId,
    pub digest_version: String,
    pub digest: Vec<u8>,
    #[sqlx(try_from = "String")]
    pub profile_id: ProfileId,
    pub profile_revision: i32,
    pub accepted_at: DateTime<Utc>,
    pub key_reused: bool,
}

pub(super) async fn acceptance_receipt(
    tx: &mut PgConnection,
    application_id: ApplicationId,
    session_id: SessionId,
    key: &str,
    run_id: RunId,
) -> Result<Option<SubmissionReceipt>, StoreError> {
    Ok(query_as(
        "SELECT * FROM submission_receipt
         WHERE application_id = $1::uuid AND session_id = $2::uuid
           AND idempotency_key = $3::text AND run_id = $4::uuid
           AND accepted_at > statement_timestamp() - submission_receipt_retention()
           AND NOT key_reused AND octet_length(digest) = 32",
    )
    .bind(application_id.0)
    .bind(session_id.0)
    .bind(key)
    .bind(run_id.0)
    .fetch_optional(tx)
    .await?)
}
