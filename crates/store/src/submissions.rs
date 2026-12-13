use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, ProfileId, RunId, RunStatus, SessionId};
use sqlx::{FromRow, PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::StoreError;
use crate::runs::{Capacity, CapacityColumns, RunWithProfile, run_with_profile_sql};
use crate::sessions::{ActorScope, AdmissionLock, lock_application_for_admission};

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

pub(crate) async fn acceptance_receipt(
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

pub struct SubmissionDigest<'a> {
    pub version: &'a str,
    pub value: &'a [u8],
}

#[derive(Debug)]
pub struct ReconciledSubmission {
    pub receipt: SubmissionReceipt,
    pub run: Option<RunWithProfile>,
    pub capacity: Capacity,
}

#[derive(Debug)]
pub enum ReconcileSubmissionOutcome {
    Accepted(Box<ReconciledSubmission>),
    Absent,
    Conflict,
    Unresolved,
}

pub async fn reconcile_submission(
    pool: &PgPool,
    scope: ActorScope<'_>,
    session_id: SessionId,
    key: &str,
    digest: SubmissionDigest<'_>,
) -> Result<ReconcileSubmissionOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    lock_application_for_admission(&mut tx, scope.application_id, AdmissionLock::Shared).await?;
    let outcome = reconcile(&mut tx, scope, session_id, key, digest).await?;
    tx.commit().await?;
    Ok(outcome)
}

async fn reconcile(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    session_id: SessionId,
    key: &str,
    digest: SubmissionDigest<'_>,
) -> Result<ReconcileSubmissionOutcome, StoreError> {
    // Read the marker before the receipts so a completed backfill guarantees visibility.
    let backfill = query_scalar::<_, bool>("SELECT done FROM submission_receipt_backfill WHERE id")
        .fetch_optional(&mut *tx)
        .await?;
    let session = query_as::<_, (DateTime<Utc>, bool)>(
        "SELECT created_at, submission_receipt_coverage FROM session
         WHERE application_id = $1::uuid AND id = $2::uuid AND tenant_id = $3::text AND actor_id = $4::text
           AND work_id IS NULL AND workflow_id IS NULL
           AND deletion_requested_at IS NULL AND route_deletion_requested_at IS NULL",
    )
    .bind(scope.application_id.0).bind(session_id.0).bind(scope.tenant_id).bind(scope.actor_id)
    .fetch_optional(&mut *tx).await?;
    let Some((created_at, coverage)) = session else {
        return Ok(ReconcileSubmissionOutcome::Unresolved);
    };
    if !coverage && backfill != Some(true) {
        return Ok(ReconcileSubmissionOutcome::Unresolved);
    }
    let receipt = query_as::<_, SubmissionReceipt>(
        "SELECT * FROM submission_receipt
         WHERE application_id = $1::uuid AND session_id = $2::uuid AND idempotency_key = $3::text",
    )
    .bind(scope.application_id.0)
    .bind(session_id.0)
    .bind(key)
    .fetch_optional(&mut *tx)
    .await?;
    // Measure after reading the receipt so concurrent cleanup cannot make expired history look covered.
    let cutoff = query_scalar::<_, DateTime<Utc>>(
        "SELECT statement_timestamp() - submission_receipt_retention()",
    )
    .fetch_one(&mut *tx)
    .await?;
    let Some(receipt) = receipt else {
        return Ok(if coverage && created_at > cutoff {
            ReconcileSubmissionOutcome::Absent
        } else {
            ReconcileSubmissionOutcome::Unresolved
        });
    };
    if receipt.accepted_at <= cutoff
        || receipt.key_reused
        || receipt.digest_version != digest.version
        || receipt.digest.len() != 32
    {
        return Ok(ReconcileSubmissionOutcome::Unresolved);
    }
    if receipt.digest != digest.value {
        return Ok(ReconcileSubmissionOutcome::Conflict);
    }
    let run = query_as::<_, RunWithProfile>(run_with_profile_sql!(
        "s.tenant_id = $2::text AND s.actor_id = $3::text
         AND r.session_id = $4::uuid AND r.idempotency_key = $5::text AND r.id = $6::uuid"
    ))
    .bind(scope.application_id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(session_id.0)
    .bind(key)
    .bind(receipt.run_id.0)
    .fetch_optional(&mut *tx)
    .await?;
    let capacity = if run
        .as_ref()
        .is_some_and(|run| run.run.status == RunStatus::Queued)
    {
        query_as::<_, CapacityColumns>(
            "SELECT capacity_reason, capacity_retry_at FROM run
             WHERE application_id = $1::uuid AND id = $2::uuid AND status = 'queued'",
        )
        .bind(scope.application_id.0)
        .bind(receipt.run_id.0)
        .fetch_optional(tx)
        .await?
        .map_or(Capacity::Unblocked, Capacity::from)
    } else {
        Capacity::Unblocked
    };
    Ok(ReconcileSubmissionOutcome::Accepted(Box::new(
        ReconciledSubmission {
            receipt,
            run,
            capacity,
        },
    )))
}
