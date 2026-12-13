use patina_contracts::ApplicationId;
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::StoreError;

async fn lock_pending_session(
    connection: &mut PgConnection,
    application: Option<ApplicationId>,
) -> Result<Option<(Uuid, Uuid)>, StoreError> {
    Ok(query_as::<_, (Uuid, Uuid)>(
        "SELECT s.application_id, s.id FROM session s
         WHERE ($1::uuid IS NULL OR s.application_id = $1)
           AND ((s.deletion_requested_at IS NOT NULL AND s.workflow_id IS NULL) OR s.workflow_retired)
           AND s.route_id IS NULL AND s.work_id IS NULL
           AND s.native_state IS NULL AND s.native_placement_generation IS NULL
           AND s.session_file_prefix_pending IS FALSE
           AND NOT EXISTS (SELECT 1 FROM session_file f
                           WHERE (f.application_id, f.session_id) = (s.application_id, s.id))
           AND NOT EXISTS (SELECT 1 FROM native_session_copy c
                           WHERE (c.application_id, c.session_id) = (s.application_id, s.id))
           AND NOT EXISTS (SELECT 1 FROM native_checkpoint_bundle b
                           WHERE (b.application_id, b.session_id) = (s.application_id, s.id))
           AND NOT EXISTS (
               SELECT 1 FROM run r
               WHERE (r.application_id, r.session_id) = (s.application_id, s.id)
                 AND (s.workflow_retired OR r.finished_at IS NULL OR r.work_id IS NOT NULL OR r.workflow_id IS NOT NULL)
           )
           AND NOT EXISTS (
               SELECT 1 FROM run r JOIN runner_reservation rr
                   ON (rr.application_id, rr.run_id) = (r.application_id, r.id)
               WHERE (r.application_id, r.session_id) = (s.application_id, s.id)
                 AND rr.released_at IS NULL
           )
         ORDER BY s.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED",
    )
    .bind(application.map(|id| id.0))
    .fetch_optional(connection)
    .await?)
}

pub async fn delete_pending_session_batch(
    pool: &PgPool,
    application: Option<ApplicationId>,
    run_limit: u32,
    event_limit: u32,
) -> Result<bool, StoreError> {
    if run_limit == 0 || event_limit == 0 {
        return Ok(false);
    }
    let mut tx = pool.begin().await?;
    let pending = lock_pending_session(&mut tx, application).await?;
    let Some((app, session)) = pending else {
        return Ok(false);
    };

    let runs: Vec<Uuid> = query_scalar(
        "SELECT id FROM run WHERE application_id = $1 AND session_id = $2
         ORDER BY idempotency_key LIMIT $3 FOR UPDATE",
    )
    .bind(app)
    .bind(session)
    .bind(i64::from(run_limit))
    .fetch_all(&mut *tx)
    .await?;
    if runs.is_empty() {
        query(
            "UPDATE operator_reported_usage SET run_id = NULL, session_id = NULL, tags = NULL
             WHERE (application_id, session_id) = ($1, $2)",
        )
        .bind(app)
        .bind(session)
        .execute(&mut *tx)
        .await?;
        query("DELETE FROM session WHERE application_id = $1 AND id = $2")
            .bind(app)
            .bind(session)
            .execute(&mut *tx)
            .await?;
    } else {
        query(
            "WITH batch AS MATERIALIZED (
                 SELECT e.run_id, e.seq
                 FROM unnest($2::uuid[]) AS selected(id)
                 CROSS JOIN LATERAL (
                     SELECT run_id, seq FROM run_event
                     WHERE application_id = $1 AND run_id = selected.id
                     ORDER BY seq LIMIT $3
                 ) e
                 LIMIT $3
             ), marked AS (
                 UPDATE run SET events_purged_at = now()
                 WHERE application_id = $1 AND id IN (SELECT run_id FROM batch)
                   AND events_purged_at IS NULL
             )
             DELETE FROM run_event e USING batch
             WHERE (e.application_id, e.run_id, e.seq) = ($1, batch.run_id, batch.seq)",
        )
        .bind(app)
        .bind(&runs)
        .bind(i64::from(event_limit))
        .execute(&mut *tx)
        .await?;

        query(
            "WITH removed AS (
                 DELETE FROM run r
                 WHERE r.application_id = $1 AND r.session_id = $2 AND r.id = ANY($3)
                   AND NOT EXISTS (SELECT 1 FROM run_event e
                                   WHERE (e.application_id, e.run_id) = (r.application_id, r.id))
                  RETURNING r.application_id, r.id, r.created_at
             ), scrubbed AS (
                 UPDATE operator_reported_usage u SET run_id = NULL, session_id = NULL, tags = NULL
                 FROM removed r WHERE (u.application_id, u.run_id) = (r.application_id, r.id)
             )
             INSERT INTO deleted_run_quota (application_id, created_at, count)
             SELECT r.application_id, r.created_at, count(*)::int
             FROM removed r JOIN application a ON a.id = r.application_id
             WHERE r.created_at > now() - a.run_retention_days * interval '24 hours'
             GROUP BY r.application_id, r.created_at ORDER BY r.created_at
             ON CONFLICT (application_id, created_at)
             DO UPDATE SET count = deleted_run_quota.count + EXCLUDED.count",
        )
        .bind(app)
        .bind(session)
        .bind(&runs)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

pub async fn purge_expired_run_events(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<u64, StoreError> {
    let purged = query(
        "WITH due AS (
             SELECT r.application_id, r.id
             FROM run r
             JOIN application a ON a.id = r.application_id
             JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
             WHERE ($1::uuid IS NULL OR r.application_id = $1)
               AND r.events_purged_at IS NULL AND r.finished_at IS NOT NULL
               AND r.workflow_id IS NOT DISTINCT FROM s.workflow_id
               AND (s.workflow_id IS NULL OR s.workflow_retired)
               AND (r.work_id IS NULL OR NOT work_pin_valid(r.application_id, r.work_id, s.profile_id, s.profile_revision, s.route_id))
               AND s.deletion_requested_at IS NULL AND s.route_deletion_requested_at IS NULL
               AND r.finished_at < now() - make_interval(days => a.event_retention_days)
             ORDER BY r.finished_at, r.id
             LIMIT $2 FOR UPDATE OF r SKIP LOCKED
         ), removed AS (
             DELETE FROM run_event e USING due
             WHERE (e.application_id, e.run_id) = (due.application_id, due.id)
         )
         UPDATE run r SET events_purged_at = now()
         FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)",
    )
    .bind(application.map(|app| app.0))
    .bind(i64::from(limit))
    .execute(pool)
    .await?;
    Ok(purged.rows_affected())
}

pub async fn delete_expired_runs(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<u64, StoreError> {
    crate::settlements::maintain(pool, application, limit).await?;
    let mut tx = pool.begin().await?;
    let due: Vec<(Uuid, Uuid)> = query_as(
        "SELECT r.application_id, r.id
             FROM run r
             JOIN application a ON a.id = r.application_id
             JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
             WHERE ($1::uuid IS NULL OR r.application_id = $1)
               AND r.events_purged_at IS NOT NULL
               AND r.workflow_id IS NOT DISTINCT FROM s.workflow_id
               AND (s.workflow_id IS NULL OR s.workflow_retired)
               AND (r.work_id IS NULL OR NOT work_pin_valid(r.application_id, r.work_id, s.profile_id, s.profile_revision, s.route_id))
               AND NOT EXISTS (
                   SELECT 1 FROM work w JOIN work_segment segment
                       ON (segment.application_id, segment.work_id) = (w.application_id, w.id)
                   WHERE (w.application_id, w.id, segment.run_id) = (r.application_id, r.work_id, r.id)
                     AND w.status = 'open' AND segment.cursor IS NULL
               )
               AND s.deletion_requested_at IS NULL AND s.route_deletion_requested_at IS NULL
               AND r.finished_at < now() - a.run_retention_days * interval '24 hours'
               AND NOT EXISTS (SELECT 1 FROM run_event e
                               WHERE (e.application_id, e.run_id) = (r.application_id, r.id))
               AND NOT EXISTS (SELECT 1 FROM runner_reservation rr
                               WHERE (rr.application_id, rr.run_id) = (r.application_id, r.id)
                                 AND rr.released_at IS NULL)
             ORDER BY r.finished_at, r.id
             LIMIT $2 FOR UPDATE OF r SKIP LOCKED",
    )
    .bind(application.map(|app| app.0))
    .bind(i64::from(limit))
    .fetch_all(&mut *tx)
    .await?;
    if due.is_empty() {
        return Ok(0);
    }
    let (applications, runs): (Vec<_>, Vec<_>) = due.into_iter().unzip();
    let deleted = query(
        "WITH due AS (SELECT * FROM unnest($1::uuid[], $2::uuid[]) AS ids(application_id, id)),
         scrubbed AS (
             UPDATE operator_reported_usage u SET run_id = NULL, session_id = NULL, tags = NULL
             FROM due WHERE (u.application_id, u.run_id) = (due.application_id, due.id)
         )
         DELETE FROM run r USING due WHERE (r.application_id, r.id) = (due.application_id, due.id)",
    )
    .bind(applications)
    .bind(runs)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(deleted.rows_affected())
}

pub async fn scrub_unretained_run_content(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<u64, StoreError> {
    let scrubbed = query(
        "WITH due AS (
             SELECT r.application_id, r.id
             FROM run r
             WHERE ($1::uuid IS NULL OR r.application_id = $1) AND r.retention = 'none'
               AND (r.delivery_result IS NOT NULL OR r.delivery_failure_message IS NOT NULL)
               AND r.retention_delivery_until <= statement_timestamp()
             ORDER BY r.retention_delivery_until, r.id
             LIMIT $2 FOR UPDATE SKIP LOCKED
         )
         UPDATE run r SET delivery_result = NULL, delivery_failure_message = NULL
         FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)",
    )
    .bind(application.map(|app| app.0))
    .bind(i64::from(limit))
    .execute(pool)
    .await?;
    Ok(scrubbed.rows_affected())
}
