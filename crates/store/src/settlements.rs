use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, v1::SettlementRecord};
use sqlx::{AssertSqlSafe, FromRow, PgPool, query, query_as, query_scalar, types::Json};
use uuid::Uuid;

use crate::StoreError;

macro_rules! visible_settlement {
    () => {
        "(
           (p.record->>'accounting' IS NULL AND EXISTS (
             SELECT 1 FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
             WHERE (r.application_id, r.id) = (p.application_id, p.subject_id)
               AND r.workflow_id IS NULL AND s.split_owner_node_id IS NULL AND s.deletion_requested_at IS NULL
           )) OR (p.record->>'accounting' IS NOT NULL AND EXISTS (
             SELECT 1 FROM credit_reservation c
             WHERE (c.application_id, c.tenant_id, c.run_id) = (p.application_id, p.tenant_id, p.subject_id)
               AND c.workflow_id IS NULL AND c.actor_id = p.actor_id AND COALESCE(c.visible_until > statement_timestamp(), true)
               AND NOT EXISTS (SELECT FROM session s WHERE (s.application_id,s.id)=(c.application_id,c.session_id)
                               AND s.split_owner_node_id IS NOT NULL)
           ))
         )"
    };
}

macro_rules! settlement_columns {
    () => {
        "SELECT p.position, p.kind, p.subject_id, p.record || jsonb_build_object(
           'usageSequence', p.usage_sequence, 'accountingRevision', p.accounting_revision
         ) AS record
         FROM settlement_record p WHERE p.application_id = $1 AND p.position <= $2 AND p.kind = 'run_settlement'"
    };
}

#[derive(Clone, Copy)]
pub enum SettlementOffset<'a> {
    Feed(i64),
    Snapshot(Option<(&'a str, Uuid)>),
}

#[derive(FromRow)]
pub struct SettlementRow {
    pub position: i64,
    pub kind: String,
    pub subject_id: Uuid,
    pub record: Json<SettlementRecord>,
}

pub struct SettlementRows {
    pub rows: Vec<SettlementRow>,
    pub has_more: bool,
    pub upper: i64,
    pub now: DateTime<Utc>,
}

pub async fn settlement_cursor_key(
    pool: &PgPool,
    application_id: ApplicationId,
) -> Result<Uuid, StoreError> {
    query("INSERT INTO settlement_watermark (application_id) VALUES ($1) ON CONFLICT DO NOTHING")
        .bind(application_id.0)
        .execute(pool)
        .await?;
    Ok(
        query_scalar("SELECT cursor_key FROM settlement_watermark WHERE application_id = $1")
            .bind(application_id.0)
            .fetch_one(pool)
            .await?,
    )
}

pub async fn read_settlements(
    pool: &PgPool,
    application_id: ApplicationId,
    offset: SettlementOffset<'_>,
    upper: Option<i64>,
    limit: u32,
) -> Result<Option<SettlementRows>, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let (position, floor, now): (i64, i64, DateTime<Utc>) = query_as(
        "SELECT position, floor, statement_timestamp() FROM settlement_watermark
         WHERE application_id = $1",
    )
    .bind(application_id.0)
    .fetch_one(&mut *tx)
    .await?;
    let upper = upper.unwrap_or(position);
    if upper > position || matches!(offset, SettlementOffset::Feed(after) if after < floor) {
        return Ok(None);
    }
    let read_limit = i64::from(limit) + 1;
    let mut rows: Vec<SettlementRow> = match offset {
        SettlementOffset::Feed(after) => {
            query_as(concat!(
                settlement_columns!(),
                " AND p.position > $3 AND ",
                visible_settlement!(),
                " ORDER BY p.position LIMIT $4"
            ))
            .bind(application_id.0)
            .bind(upper)
            .bind(after)
            .bind(read_limit)
            .fetch_all(&mut *tx)
            .await?
        }
        SettlementOffset::Snapshot(after) => {
            let (kind, id) = after.unwrap_or(("", Uuid::nil()));
            query_as(concat!(
                settlement_columns!(),
                " AND (p.kind, p.subject_id) > ($3, $4) AND ",
                visible_settlement!(),
                " AND NOT EXISTS (
                    SELECT 1 FROM settlement_record n
                    WHERE (n.application_id, n.kind, n.subject_id) = (p.application_id, p.kind, p.subject_id)
                      AND n.position > p.position AND n.position <= $2
                  )
                  ORDER BY p.kind, p.subject_id, p.position DESC LIMIT $5"
            ))
            .bind(application_id.0)
            .bind(upper)
            .bind(kind)
            .bind(id)
            .bind(read_limit)
            .fetch_all(&mut *tx)
            .await?
        }
    };
    tx.commit().await?;
    let limit = limit as usize;
    let has_more = rows.len() > limit;
    rows.truncate(limit);
    Ok(Some(SettlementRows {
        rows,
        has_more,
        upper,
        now,
    }))
}

pub async fn publish_pending(
    pool: &PgPool,
    application_id: Option<ApplicationId>,
    limit: i32,
) -> Result<(), StoreError> {
    let applications: Vec<Uuid> = query_scalar(
        "SELECT c.application_id FROM settlement_capture c
         WHERE $1::uuid IS NULL OR c.application_id = $1
         GROUP BY c.application_id ORDER BY min(c.id) LIMIT 8",
    )
    .bind(application_id.map(|id| id.0))
    .fetch_all(pool)
    .await?;
    for id in applications {
        query("SELECT publish_settlement_batch($1, $2)")
            .bind(id)
            .bind(limit)
            .execute(pool)
            .await?;
    }
    seed_capture(pool).await
}

async fn seed_capture(pool: &PgPool) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let job: Option<(String, Uuid, Uuid)> = query_as(
        "SELECT kind, application_id, subject_id FROM settlement_backfill
         WHERE NOT done AND kind IN ('run', 'credit') ORDER BY kind LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((kind, application, subject)) = job else {
        return Ok(());
    };
    let (table, id, filter, capture) = match kind.as_str() {
        "run" => (
            "run",
            "id",
            "s.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')",
            "seed_run_settlement",
        ),
        "credit" => (
            "credit_reservation",
            "run_id",
            "s.actor_id IS NOT NULL",
            "seed_run_settlement",
        ),
        _ => {
            return Err(StoreError::Query(sqlx::Error::Protocol(
                "invalid settlement backfill kind".into(),
            )));
        }
    };
    let sql = format!(
        "WITH captured AS MATERIALIZED (
           SELECT s.application_id, s.{id} AS subject_id, {capture}(s.application_id, s.{id})
           FROM {table} s WHERE (s.application_id, s.{id}) > ($1, $2) AND {filter}
           ORDER BY s.application_id, s.{id} LIMIT 32
         )
         SELECT application_id, subject_id, count(*) OVER () FROM captured
         ORDER BY application_id DESC, subject_id DESC LIMIT 1",
    );
    let last: Option<(Uuid, Uuid, i64)> = query_as(AssertSqlSafe(sql))
        .bind(application)
        .bind(subject)
        .fetch_optional(&mut *tx)
        .await?;
    let (application, subject, size) = last.unwrap_or((application, subject, 0));
    query("UPDATE settlement_backfill SET application_id = $2, subject_id = $3, done = $4 WHERE kind = $1")
        .bind(kind)
        .bind(application)
        .bind(subject)
        .bind(size < 32)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn maintain(
    pool: &PgPool,
    application_id: Option<ApplicationId>,
    limit: u32,
) -> Result<(), StoreError> {
    if crate::execution::MAINTENANCE_POLICIES.contains(&crate::execution::ROOT_LEDGER) {
        recover_provider_attempts(pool, application_id, limit).await?;
    }
    settle_abandoned_calls(pool, application_id, limit).await?;
    purge_history(pool, application_id, limit).await
}

async fn recover_provider_attempts(
    pool: &PgPool,
    application_id: Option<ApplicationId>,
    limit: u32,
) -> Result<(), StoreError> {
    // Select without taking the charge lock. Reconciliation locks the root
    // first and checks the current lease again before moving any balance.
    let runs:Vec<(Uuid,Uuid)>=query_as(
        "SELECT c.application_id,c.run_id FROM execution_charge c
         LEFT JOIN run r ON (r.application_id,r.id)=(c.application_id,c.run_id)
         JOIN execution_node n ON (n.application_id,n.root_id,n.id)=(c.application_id,c.root_id,c.node_id)
         WHERE ($1::uuid IS NULL OR c.application_id=$1) AND c.kind='model' AND EXISTS (SELECT FROM execution_root e WHERE (e.application_id,e.id)=(c.application_id,c.root_id) AND (e.kind='run' OR e.ledger_format=2))
           AND c.state IN ('authorized','dispatched')
           AND (r.id IS NULL OR r.status IN ('succeeded','failed','cancelled','needs_attention')
                OR (c.state='authorized' AND n.released_at IS NOT NULL)
                OR (c.state='dispatched' AND (r.status<>'running' OR r.fence<>c.dispatch_fence
                    OR r.lease_expires_at<=statement_timestamp())))
         ORDER BY c.created_at,c.application_id,c.root_id,c.id LIMIT $2")
        .bind(application_id.map(|a|a.0)).bind(i64::from(limit)).fetch_all(pool).await?;
    for (app, run) in runs {
        crate::ledger::provider::recover_abandoned(
            pool,
            ApplicationId(app),
            patina_contracts::RunId(run),
        )
        .await?;
    }
    Ok(())
}

async fn settle_abandoned_calls(
    pool: &PgPool,
    application_id: Option<ApplicationId>,
    limit: u32,
) -> Result<(), StoreError> {
    let batch = i32::try_from(limit).unwrap_or(i32::MAX);
    // A worker that died mid-call never records the finish. Once the run has ended and a later
    // attempt called the model, or the run ended long enough ago that no cancellation grace is
    // still running, finishing the call without usage settles it at its estimate; exact usage
    // that still arrives corrects it once.
    query(
        "WITH abandoned AS (
           SELECT c.application_id, c.id FROM model_call_credit h
           JOIN operator_model_call c ON (c.application_id, c.id) = (h.application_id, h.call_id)
           LEFT JOIN run r ON (r.application_id, r.id) = (h.application_id, h.run_id)
           WHERE ($1::uuid IS NULL OR h.application_id = $1)
             AND c.execution_policy_version = ANY($3) AND NOT h.ledger_projection
             AND (r.id IS NULL OR r.execution_policy_version = ANY($3))
             AND h.committed IS NULL AND c.finished_at IS NULL
             AND (r.id IS NULL
                  OR (r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')
                      AND (r.updated_at < statement_timestamp() - interval '10 minutes'
                           OR EXISTS (SELECT FROM operator_model_call later
                                      WHERE (later.application_id, later.run_id) = (c.application_id, c.run_id)
                                        AND later.attempt_id <> c.attempt_id
                                        AND later.started_at > c.started_at))))
           ORDER BY c.application_id, c.id LIMIT $2
           FOR NO KEY UPDATE OF c SKIP LOCKED
         )
         UPDATE operator_model_call c SET abandoned = true, finished_at = GREATEST(clock_timestamp(), c.started_at)
         FROM abandoned WHERE (c.application_id, c.id) = (abandoned.application_id, abandoned.id)",
    )
    .bind(application_id.map(|id| id.0))
    .bind(i64::from(limit))
    .bind(crate::execution::LEGACY_POLICIES)
    .execute(pool)
    .await?;
    let stranded: Vec<(Uuid, Uuid)> = query_as(
        "SELECT DISTINCT h.application_id, h.run_id FROM model_call_credit h
         JOIN operator_model_call c ON (c.application_id, c.id) = (h.application_id, h.call_id)
         LEFT JOIN run r ON (r.application_id, r.id) = (h.application_id, h.run_id)
         WHERE ($1::uuid IS NULL OR h.application_id = $1)
           AND c.execution_policy_version = ANY($3) AND NOT h.ledger_projection
           AND (r.id IS NULL OR r.execution_policy_version = ANY($3))
           AND h.committed IS NULL AND c.finished_at IS NOT NULL
           AND (r.id IS NULL OR r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention'))
         ORDER BY h.application_id, h.run_id LIMIT $2",
    )
    .bind(application_id.map(|id| id.0))
    .bind(batch)
    .bind(crate::execution::LEGACY_POLICIES)
    .fetch_all(pool)
    .await?;
    for (application, run) in stranded {
        query("SELECT settle_run_model_call_credit($1, $2)")
            .bind(application)
            .bind(run)
            .execute(pool)
            .await?;
    }
    query("SELECT expire_credit_reviews($1, $2, $3)")
        .bind(batch)
        .bind(application_id.map(|id| id.0))
        .bind(crate::execution::LEGACY_POLICIES)
        .execute(pool)
        .await?;
    Ok(())
}

async fn purge_history(
    pool: &PgPool,
    application_id: Option<ApplicationId>,
    limit: u32,
) -> Result<(), StoreError> {
    query(
        "WITH due AS (
           SELECT application_id, tenant_id, run_id FROM credit_reservation
           WHERE ($1::uuid IS NULL OR application_id = $1)
             AND session_id IS NOT NULL AND visible_until <= statement_timestamp()
           ORDER BY visible_until LIMIT $2 FOR NO KEY UPDATE SKIP LOCKED
         )
         UPDATE credit_reservation r SET session_id = NULL, actor_id = NULL FROM due
         WHERE (r.application_id, r.tenant_id, r.run_id) = (due.application_id, due.tenant_id, due.run_id)",
    )
    .bind(application_id.map(|id| id.0))
    .bind(i64::from(limit))
    .execute(pool)
    .await?;
    query(concat!(
        "WITH visible AS NOT MATERIALIZED (
           SELECT p.application_id, p.position, p.published_at, p.kind, p.subject_id, ",
        visible_settlement!(),
        " AS visible FROM settlement_record p
           WHERE ($1::uuid IS NULL OR p.application_id = $1)
             AND p.kind = 'run_settlement'
             AND p.published_at < statement_timestamp() - interval '1 day'
         ), expired AS (
           SELECT p.application_id, p.position, NOT v.visible AS hidden
           FROM visible v JOIN settlement_record p USING (application_id, position)
           WHERE NOT v.visible OR EXISTS (
             SELECT 1 FROM settlement_record n
             WHERE (n.application_id, n.kind, n.subject_id) = (p.application_id, p.kind, p.subject_id)
               AND n.position > p.position AND n.published_at < statement_timestamp() - interval '1 day'
           )
           ORDER BY p.published_at, p.application_id, p.position LIMIT $2 FOR UPDATE OF p SKIP LOCKED
         ), removed AS (
           DELETE FROM settlement_record p USING expired e
           WHERE (p.application_id, p.position) = (e.application_id, e.position)
           RETURNING p.application_id, p.position, e.hidden
         ), floors AS (
           SELECT application_id, max(position) AS floor FROM removed WHERE NOT hidden GROUP BY application_id
         )
         UPDATE settlement_watermark w SET floor = GREATEST(w.floor, f.floor)
         FROM floors f WHERE w.application_id = f.application_id"
    ))
    .bind(application_id.map(|id| id.0))
    .bind(i64::from(limit))
    .execute(pool)
    .await?;
    Ok(())
}
