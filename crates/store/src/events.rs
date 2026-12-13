use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, RunId, RunStatus};
use serde_json::Value;
use sqlx::{FromRow, PgPool, query_as, query_scalar};
use uuid::Uuid;

use crate::StoreError;
use crate::execution::RunFence;
use crate::rows::DbRunStatus;

#[derive(Debug, FromRow)]
pub struct RunEvent {
    #[sqlx(try_from = "Uuid")]
    pub application_id: ApplicationId,
    #[sqlx(try_from = "Uuid")]
    pub run_id: RunId,
    pub seq: i32,
    pub r#type: String,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Copy)]
pub enum EventAccess {
    Application,
    Operator,
}

#[derive(FromRow)]
pub struct PublishedTextPart {
    pub id: String,
    pub text: String,
    pub completed: bool,
}

/// Reads the last text part to restore the deltas committed before a worker stopped.
pub async fn last_published_text_part(
    pool: &PgPool,
    run: RunFence,
) -> Result<Option<PublishedTextPart>, StoreError> {
    Ok(query_as(
        "WITH started AS (
             SELECT e.seq, e.payload->>'partId' AS id FROM run_event e
             JOIN run r ON (r.application_id, r.id) = (e.application_id, e.run_id)
             WHERE (e.application_id, e.run_id) = ($1, $2) AND r.fence = $3
               AND e.type = 'text.started'
             ORDER BY e.seq DESC LIMIT 1
         )
         SELECT id,
             COALESCE(string_agg(e.payload->>'delta', '' ORDER BY e.seq)
                 FILTER (WHERE e.type = 'text.delta'), '') AS text,
             COALESCE(bool_or(e.type = 'text.completed'), false) AS completed
         FROM started LEFT JOIN run_event e
          ON (e.application_id, e.run_id) = ($1, $2) AND e.seq > started.seq
          AND e.payload->>'partId' = started.id
         GROUP BY id",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(pool)
    .await?)
}

pub async fn list_run_events(
    pool: &PgPool,
    application_id: ApplicationId,
    run_id: RunId,
    after: i32,
    limit: i64,
) -> Result<Vec<RunEvent>, StoreError> {
    list_run_events_with_access(
        pool,
        application_id,
        EventAccess::Application,
        run_id,
        after,
        limit,
    )
    .await
}

pub async fn list_run_events_with_access(
    pool: &PgPool,
    application_id: ApplicationId,
    access: EventAccess,
    run_id: RunId,
    after: i32,
    limit: i64,
) -> Result<Vec<RunEvent>, StoreError> {
    Ok(query_as(
        "SELECT e.application_id, e.run_id, e.seq, e.type, e.created_at,
                CASE WHEN NOT $5 AND jsonb_typeof(e.payload) = 'object'
                     THEN e.payload - 'workspaceDrops' ELSE e.payload END AS payload
         FROM run_event e JOIN run r ON (r.application_id, r.id) = (e.application_id, e.run_id)
         WHERE (e.application_id, e.run_id) = ($1::uuid, $2::uuid) AND e.seq > $3::int
           AND ($5 OR (r.workflow_id IS NULL AND e.type <> 'files.dropped' AND
                       (r.work_id IS NULL OR work_payload_visible(r.application_id, r.work_id))))
         ORDER BY e.seq LIMIT $4::bigint",
    )
    .bind(application_id.0)
    .bind(run_id.0)
    .bind(after)
    .bind(limit)
    .bind(matches!(access, EventAccess::Operator))
    .fetch_all(pool)
    .await?)
}

pub async fn deliver_terminal_event(pool: &PgPool, event: &mut RunEvent) -> Result<(), StoreError> {
    if !matches!(event.r#type.as_str(), "run.succeeded" | "run.failed") {
        return Ok(());
    }
    let payload = query_scalar(
        "SELECT CASE $3::text
             WHEN 'run.succeeded' THEN jsonb_set($4::jsonb, '{result}', r.delivery_result)
             WHEN 'run.failed' THEN jsonb_set($4::jsonb, '{failure,message}', to_jsonb(r.delivery_failure_message))
         END
         FROM run r WHERE (r.application_id, r.id) = ($1, $2)
           AND statement_timestamp() < r.retention_delivery_until",
    )
    .bind(event.application_id.0)
    .bind(event.run_id.0)
    .bind(&event.r#type)
    .bind(&event.payload)
    .fetch_optional(pool)
    .await?
    .flatten();
    if let Some(payload) = payload {
        event.payload = payload;
    }
    Ok(())
}

#[derive(Debug, FromRow)]
pub struct RunProgress {
    #[sqlx(try_from = "Uuid")]
    pub application_id: ApplicationId,
    #[sqlx(try_from = "DbRunStatus")]
    pub status: RunStatus,
    pub last_event_seq: i32,
    pub events_purged: bool,
}

#[derive(Debug)]
pub enum RunProgressOutcome {
    Found(RunProgress),
    Missing,
}

pub async fn find_run_progress(
    pool: &PgPool,
    application_id: ApplicationId,
    run_id: RunId,
) -> Result<RunProgressOutcome, StoreError> {
    find_run_progress_with_access(pool, application_id, EventAccess::Application, run_id).await
}

pub async fn find_run_progress_with_access(
    pool: &PgPool,
    application_id: ApplicationId,
    access: EventAccess,
    run_id: RunId,
) -> Result<RunProgressOutcome, StoreError> {
    let row = query_as(
        "SELECT r.application_id, r.status, r.last_event_seq, r.events_purged_at IS NOT NULL AS events_purged
         FROM run r
         WHERE (r.application_id, r.id) = ($1::uuid, $2::uuid)
           AND ($3 OR (r.workflow_id IS NULL AND
                       (r.work_id IS NULL OR work_payload_visible(r.application_id, r.work_id))))",
    )
    .bind(application_id.0)
    .bind(run_id.0)
    .bind(matches!(access, EventAccess::Operator))
    .fetch_optional(pool)
    .await?;
    Ok(row.map_or(RunProgressOutcome::Missing, RunProgressOutcome::Found))
}

pub async fn find_operator_run_progress(
    pool: &PgPool,
    run_id: RunId,
) -> Result<RunProgressOutcome, StoreError> {
    let row = query_as(
        "SELECT application_id, status, last_event_seq, events_purged_at IS NOT NULL AS events_purged
         FROM run WHERE id = $1",
    )
    .bind(run_id.0)
    .fetch_optional(pool)
    .await?;
    Ok(row.map_or(RunProgressOutcome::Missing, RunProgressOutcome::Found))
}
