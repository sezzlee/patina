//! The object is invisible to readers until its upload has committed under the run fence.

use patina_contracts::{ApplicationId, SessionId, v1::SESSION_RESULTS_MAX_BYTES};
use sqlx::{PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    run::fence::{RunFence, lock_run_fence},
    session::session_files::{session_file_prefix, track_prefix},
};

#[derive(sqlx::FromRow)]
pub struct ResultObject {
    pub name: String,
    pub object_key: String,
    pub sha256: Vec<u8>,
    pub size_bytes: i32,
}

pub enum StageResult {
    Staged(String),
    Unavailable,
}

pub enum FindResult {
    Found(Vec<ResultObject>),
    NotFound,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PublishResult {
    Published,
    SessionLimit,
    Unavailable,
}

/// Registers the object key before upload so the sweeper can find interrupted uploads.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn stage(
    pool: &PgPool,
    run: RunFence,
    session: SessionId,
    name: &str,
    size_bytes: i32,
    sha256: &[u8; 32],
) -> Result<StageResult, StoreError> {
    stage_output(pool, run, session, name, size_bytes, sha256, None).await
}

/// A job can publish its already produced streams during cancellation cleanup.
pub async fn stage_output(
    pool: &PgPool,
    run: RunFence,
    session: SessionId,
    name: &str,
    size_bytes: i32,
    sha256: &[u8; 32],
    job: Option<patina_execution::jobs::JobId>,
) -> Result<StageResult, StoreError> {
    let object_key = format!(
        "{}results/{}",
        session_file_prefix(run.application_id, session),
        Uuid::now_v7()
    );
    let mut tx = pool.begin().await?;
    let ledger = crate::ledger::Guard::for_fence(&mut tx, run).await?;
    lock_run_fence(&mut tx, run).await?;
    let staged: Option<String> = query_scalar(
        "WITH live AS (
             SELECT r.application_id, r.session_id, r.id, r.fence FROM run r
             WHERE (r.application_id, r.id, r.fence, r.session_id) = ($1, $2, $3, $4)
               AND r.status = 'running' AND r.lease_expires_at > clock_timestamp()
               AND (($9::uuid IS NULL AND r.cancel_requested_at IS NULL)
                OR EXISTS (SELECT FROM box_job j
                   WHERE (j.application_id,j.run_id,j.fence,j.tool_call_id)=(r.application_id,r.id,r.fence,$9)
                     AND j.final_status IS NULL))
         )
         INSERT INTO run_result (application_id, session_id, run_id, fence,
                                 name, object_key, sha256, size_bytes)
         SELECT application_id, session_id, id, fence, $5, $6, $7, $8 FROM live
         ON CONFLICT DO NOTHING RETURNING object_key",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(session.0)
    .bind(name)
    .bind(&object_key)
    .bind(sha256.as_slice())
    .bind(size_bytes)
    .bind(job.map(|id|id.0))
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(key) = &staged {
        // Unlike run_result, the intent survives deletion of the session prefix.
        track_prefix(
            &mut tx,
            run.application_id,
            session,
            std::slice::from_ref(key),
        )
        .await?;
    }
    let Some(guard) = ledger else {
        return Ok(StageResult::Unavailable);
    };
    if job.is_none() && !guard.permits(&mut tx, run).await? {
        return Ok(StageResult::Unavailable);
    }
    tx.commit().await?;
    Ok(staged.map_or(StageResult::Unavailable, StageResult::Staged))
}

/// Publishes a verified upload only while the original claim is active.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn publish(
    pool: &PgPool,
    run: RunFence,
    session: SessionId,
    name: &str,
) -> Result<PublishResult, StoreError> {
    publish_output(pool, run, session, name, None).await
}

/// A job can publish its already produced streams during cancellation cleanup.
pub async fn publish_output(
    pool: &PgPool,
    run: RunFence,
    session: SessionId,
    name: &str,
    job: Option<patina_execution::jobs::JobId>,
) -> Result<PublishResult, StoreError> {
    let mut tx = pool.begin().await?;
    let ledger = crate::ledger::Guard::for_fence(&mut tx, run).await?;
    lock_run_fence(&mut tx, run).await?;
    // Serialize quota reservations for the session. Publish checks the budget in the next
    // statement, whose snapshot sees the previous lock holder's reservation.
    let session_exists = query(
        "SELECT FROM session WHERE (application_id, id) = ($1, $2)
         AND deletion_requested_at IS NULL
         FOR NO KEY UPDATE",
    )
    .bind(run.application_id.0)
    .bind(session.0)
    .fetch_optional(&mut *tx)
    .await?;
    if session_exists.is_none() {
        return Ok(PublishResult::Unavailable);
    }
    let published: Option<bool> = query_scalar(
        "WITH target AS (
             SELECT o.object_key,o.published,o.published OR o.size_bytes + (
                 SELECT COALESCE(sum(size_bytes), 0) FROM run_result
                 WHERE (application_id, session_id) = ($1, $4) AND published
             ) <= $6 AS fits
             FROM run_result o JOIN run r
               ON (r.application_id, r.session_id, r.id, r.fence) =
                  (o.application_id, o.session_id, o.run_id, o.fence)
         WHERE (r.application_id, r.id, r.fence, r.session_id) = ($1, $2, $3, $4)
           AND r.status = 'running' AND r.lease_expires_at > clock_timestamp()
           AND (($7::uuid IS NULL AND r.cancel_requested_at IS NULL)
                OR EXISTS (SELECT FROM box_job j
                   WHERE (j.application_id,j.run_id,j.fence,j.tool_call_id)=(r.application_id,r.id,r.fence,$7)
                     AND j.final_status IS NULL)) AND o.name = $5
         ), claimed AS (
             DELETE FROM session_file_upload u USING target
             WHERE (u.application_id,u.session_id,u.object_key)=($1,$4,target.object_key)
               AND target.fits AND NOT u.abandoned RETURNING u.object_key
         ), published AS (
             UPDATE run_result o SET published = true FROM claimed
             WHERE (o.application_id, o.session_id, o.name, o.object_key) = ($1, $4, $5, claimed.object_key)
             RETURNING o.object_key
         )
         SELECT fits FROM target WHERE NOT fits OR target.published OR EXISTS (SELECT FROM published)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(session.0)
    .bind(name)
    .bind(SESSION_RESULTS_MAX_BYTES)
    .bind(job.map(|id|id.0))
    .fetch_optional(&mut *tx)
    .await?;
    let Some(guard) = ledger else {
        return Ok(PublishResult::Unavailable);
    };
    if job.is_none() && !guard.permits(&mut tx, run).await? {
        return Ok(PublishResult::Unavailable);
    }
    tx.commit().await?;
    Ok(match published {
        Some(true) => PublishResult::Published,
        Some(false) => PublishResult::SessionLimit,
        None => PublishResult::Unavailable,
    })
}

/// Looks up an exact result or a bounded directory page in the active run's session.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn find(
    pool: &PgPool,
    run: RunFence,
    session: SessionId,
    name: Option<&str>,
) -> Result<FindResult, StoreError> {
    let files = query_as(
        "SELECT o.name, o.object_key, o.sha256, o.size_bytes
         FROM run r JOIN run_result o
           ON (o.application_id, o.session_id) = (r.application_id, r.session_id)
         WHERE (r.application_id, r.id, r.fence, r.session_id) = ($1, $2, $3, $4)
           AND r.status = 'running' AND r.lease_expires_at > clock_timestamp()
           AND o.published AND (o.referenced OR (o.run_id, o.fence) = (r.id, r.fence))
           AND ($5::text IS NULL OR o.name = $5)
         ORDER BY o.name LIMIT 257",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(session.0)
    .bind(name)
    .fetch_all(pool)
    .await?;
    Ok(if files.is_empty() {
        FindResult::NotFound
    } else {
        FindResult::Found(files)
    })
}

#[derive(sqlx::FromRow)]
pub struct PendingObject {
    pub application_id: Uuid,
    pub session_id: Uuid,
    pub name: String,
    pub object_key: String,
}

/// Lists abandoned uploads after the storage client's request window has passed.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn abandoned(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<Vec<PendingObject>, StoreError> {
    Ok(query_as(
        "SELECT o.application_id, o.session_id, o.name, o.object_key
         FROM run_result o
         WHERE NOT o.referenced AND o.created_at < clock_timestamp() - interval '1 hour'
           AND ($1::uuid IS NULL OR o.application_id = $1)
           AND NOT EXISTS (SELECT FROM session_file_upload u
               WHERE (u.application_id,u.session_id,u.object_key)=(o.application_id,o.session_id,o.object_key))
           AND NOT EXISTS (
               SELECT FROM run r WHERE (r.application_id, r.id) = (o.application_id, o.run_id)
                 AND r.status NOT IN ('succeeded', 'failed', 'cancelled')
           )
         ORDER BY o.created_at LIMIT 100",
    )
    .bind(application.map(|id| id.0))
    .fetch_all(pool)
    .await?)
}

/// Acknowledges deletion of a staged object. Repeated acknowledgements are safe.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn discard(pool: &PgPool, object: &PendingObject) -> Result<(), StoreError> {
    query(
        "DELETE FROM run_result WHERE (application_id, session_id, name, object_key) = ($1, $2, $3, $4)
           AND NOT referenced",
    )
    .bind(object.application_id)
    .bind(object.session_id)
    .bind(&object.name)
    .bind(&object.object_key)
    .execute(pool)
    .await?;
    Ok(())
}
