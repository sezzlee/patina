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
           AND (s.split_owner_node_id IS NULL OR NOT open_split_owner(s.application_id,s.split_owner_node_id))
           AND s.session_file_prefix_pending IS FALSE
           AND NOT EXISTS (SELECT 1 FROM session_file f
                           WHERE (f.application_id, f.session_id) = (s.application_id, s.id))
           AND NOT EXISTS (
               SELECT 1 FROM run r
               WHERE (r.application_id, r.session_id) = (s.application_id, s.id)
                 AND (s.workflow_retired OR r.finished_at IS NULL OR r.workflow_id IS NOT NULL
                      OR open_split_run(r.application_id,r.execution_root_id,r.id)
                      OR plan_blocks_retention(r.application_id,r.execution_root_id)
                      OR EXISTS (SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
                        AND (e.requires_nested_workflow OR e.requires_workflow_user_catalog) AND e.state<>'closed'))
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
        // Turns outlive membership. Keep only the attribution needed by the
        // lead's outstanding waits when the member session is removed.
        query("UPDATE team_turn x SET outcome=jsonb_build_object('runId',x.run_id,'member',m.name,'status','revoked')
               FROM team_member m WHERE (x.application_id,x.session_id)=($1,$2)
               AND (m.application_id,m.session_id)=(x.application_id,x.session_id) AND x.outcome IS NOT NULL")
            .bind(app).bind(session).execute(&mut *tx).await?;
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
             ), reports AS (
                 DELETE FROM run_problem_call
                 WHERE application_id = $1 AND run_id IN (SELECT run_id FROM batch)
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
               AND s.deletion_requested_at IS NULL
               AND r.finished_at < now() - make_interval(days => a.event_retention_days)
             ORDER BY r.finished_at, r.id
             LIMIT $2 FOR UPDATE OF r SKIP LOCKED
         ), reports AS (
             DELETE FROM run_problem_call c USING due
             WHERE (c.application_id, c.run_id) = (due.application_id, due.id)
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
    crate::accounting::settlements::maintain(pool, application, limit).await?;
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
               AND s.deletion_requested_at IS NULL
               AND r.finished_at < now() - a.run_retention_days * interval '24 hours'
               AND (s.split_owner_node_id IS NULL OR NOT open_split_owner(s.application_id,s.split_owner_node_id))
               AND NOT open_split_run(r.application_id,r.execution_root_id,r.id)
               AND NOT plan_blocks_retention(r.application_id,r.execution_root_id)
               AND NOT EXISTS (SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
                 AND (e.requires_nested_workflow OR e.requires_workflow_user_catalog) AND e.state<>'closed')
               AND NOT EXISTS (SELECT 1 FROM run_event e
                               WHERE (e.application_id, e.run_id) = (r.application_id, r.id))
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
