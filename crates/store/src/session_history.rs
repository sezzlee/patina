use patina_contracts::{ApplicationId, SessionId};
use serde_json::Value;
use sqlx::{
    AssertSqlSafe, FromRow, PgConnection, PgPool, query, query_as, query_scalar, types::Json,
};

use crate::{StoreError, execution::RunFence};

pub struct HistoryItem {
    pub turn_first_seq: i64,
    pub provider: String,
    pub model: String,
    pub item: Value,
}

pub struct SessionHistory {
    pub head_seq: i64,
    pub items: Vec<HistoryItem>,
    pub turns_omitted: i64,
}

/// Stored bytes of history loaded for one run; older turns past it stay in the database.
pub const HISTORY_LOAD_MAX_BYTES: i64 = 64 * 1024 * 1024;

#[derive(serde::Serialize, serde::Deserialize)]
pub struct HistoryTurn {
    pub session_id: SessionId,
    pub base_seq: i64,
    pub provider: String,
    pub model: String,
    pub items: Vec<Value>,
    /// Complete replay through this turn after clearing results, dropping turns or summarizing.
    pub compaction: Option<Vec<Value>>,
}

#[derive(FromRow)]
struct HistoryRow {
    head_seq: i64,
    turns_omitted: i64,
    turn_first_seq: Option<i64>,
    provider: Option<String>,
    model: Option<String>,
    item: Option<Value>,
}

pub async fn load_history(
    pool: &PgPool,
    application_id: ApplicationId,
    session_id: SessionId,
) -> Result<Option<SessionHistory>, StoreError> {
    load_history_within(pool, application_id, session_id, HISTORY_LOAD_MAX_BYTES).await
}

/// Load the latest compaction, if any, and the newest whole turns within `max_bytes`.
/// The newest turn and the compaction always load.
pub async fn load_history_within(
    pool: &PgPool,
    application_id: ApplicationId,
    session_id: SessionId,
    max_bytes: i64,
) -> Result<Option<SessionHistory>, StoreError> {
    let rows = query_as::<_, HistoryRow>(
        "WITH compacted AS MATERIALIZED (
             SELECT first_seq, run_id, items, octet_length(items::text) AS payload_bytes
             FROM session_history_compaction
             WHERE (application_id, session_id) = ($1, $2)
             ORDER BY first_seq DESC LIMIT 1
         ), turns AS (
             SELECT run_id, first_seq, provider, model,
                    row_number() OVER newest AS age, sum(payload_bytes) OVER newest AS newer_bytes
             FROM session_history_turn
             WHERE (application_id, session_id) = ($1, $2)
               AND first_seq > COALESCE((SELECT first_seq FROM compacted), 0)
             WINDOW newest AS (ORDER BY first_seq DESC)
         ), kept AS (
             SELECT * FROM turns
             WHERE age = 1 OR newer_bytes <= $3 - COALESCE((SELECT payload_bytes FROM compacted), 0)
         ), replay AS (
             SELECT k.first_seq, k.provider, k.model, i.seq, i.item
             FROM kept k JOIN session_history_item i
               ON (i.application_id, i.session_id, i.run_id) = ($1, $2, k.run_id)
             UNION ALL
             SELECT c.first_seq, t.provider, t.model, e.ordinality, e.item
             FROM compacted c JOIN session_history_turn t
               ON (t.application_id, t.session_id, t.run_id) = ($1, $2, c.run_id)
             CROSS JOIN jsonb_array_elements(c.items) WITH ORDINALITY AS e(item, ordinality)
         )
         SELECT COALESCE(h.head_seq, 0) AS head_seq,
                (SELECT count(*) FROM turns) - (SELECT count(*) FROM kept) AS turns_omitted,
                k.first_seq AS turn_first_seq, k.provider, k.model, k.item
         FROM session s
         LEFT JOIN session_history h ON (h.application_id, h.session_id) = (s.application_id, s.id)
         LEFT JOIN replay k ON true
         WHERE (s.application_id, s.id) = ($1, $2)
         ORDER BY k.first_seq, k.seq",
    )
    .bind(application_id.0)
    .bind(session_id.0)
    .bind(max_bytes)
    .fetch_all(pool)
    .await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    Ok(Some(SessionHistory {
        head_seq: first.head_seq,
        turns_omitted: first.turns_omitted,
        items: rows
            .into_iter()
            .filter_map(|row| {
                Some(HistoryItem {
                    turn_first_seq: row.turn_first_seq?,
                    provider: row.provider?,
                    model: row.model?,
                    item: row.item?,
                })
            })
            .collect(),
    }))
}

const DIGEST_SQL: &str = "sha256(convert_to((CASE WHEN $9::jsonb IS NULL
    THEN jsonb_build_array($5::bigint, $6::text, $7::text, $8::jsonb)
    ELSE jsonb_build_array($5::bigint, $6::text, $7::text, $8::jsonb, $9::jsonb)
    END)::text, 'UTF8'))";

pub(crate) async fn committed_turn_matches(
    conn: &mut PgConnection,
    run: RunFence,
    turn: &HistoryTurn,
) -> Result<Option<bool>, StoreError> {
    let sql = format!(
        "SELECT payload_digest = {DIGEST_SQL}
         FROM session_history_turn
         WHERE (application_id, session_id, run_id, fence) = ($1, $2, $3, $4)"
    );
    Ok(query_scalar(AssertSqlSafe(sql))
        .bind(run.application_id.0)
        .bind(turn.session_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(turn.base_seq)
        .bind(&turn.provider)
        .bind(&turn.model)
        .bind(Json(&turn.items))
        .bind(turn.compaction.as_ref().map(Json))
        .fetch_optional(conn)
        .await?)
}

pub(crate) async fn append_turn(
    conn: &mut PgConnection,
    run: RunFence,
    turn: &HistoryTurn,
) -> Result<bool, StoreError> {
    if turn.items.is_empty() {
        return Ok(false);
    }
    if turn.base_seq == 0 {
        query(
            "INSERT INTO session_history (application_id, session_id) VALUES ($1, $2)
             ON CONFLICT (application_id, session_id) DO NOTHING",
        )
        .bind(run.application_id.0)
        .bind(turn.session_id.0)
        .execute(&mut *conn)
        .await?;
    }
    let sql = format!(
        "WITH advanced AS (
             UPDATE session_history SET head_seq = head_seq + jsonb_array_length($8::jsonb)
             WHERE (application_id, session_id, head_seq) = ($1, $2, $5::bigint)
             RETURNING head_seq
         ), turn AS (
             INSERT INTO session_history_turn
                 (application_id, session_id, run_id, first_seq, last_seq, fence, provider, model,
                  payload_digest, payload_bytes)
             SELECT $1, $2, $3, $5::bigint + 1, head_seq, $4, $6, $7, {DIGEST_SQL},
                    (SELECT COALESCE(sum(octet_length(e::text)), 0) FROM jsonb_array_elements($8::jsonb) e)
             FROM advanced
             RETURNING application_id, session_id, run_id, first_seq
         ), compacted AS (
             INSERT INTO session_history_compaction (application_id, session_id, run_id, first_seq, items)
             SELECT application_id, session_id, run_id, first_seq, $9::jsonb
             FROM turn WHERE $9::jsonb IS NOT NULL
         )
         INSERT INTO session_history_item (application_id, session_id, run_id, seq, item)
         SELECT application_id, session_id, run_id, $5::bigint + ordinality, item
         FROM turn CROSS JOIN jsonb_array_elements($8::jsonb) WITH ORDINALITY AS items(item, ordinality)"
    );
    let result = query(AssertSqlSafe(sql))
        .bind(run.application_id.0)
        .bind(turn.session_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(turn.base_seq)
        .bind(&turn.provider)
        .bind(&turn.model)
        .bind(Json(&turn.items))
        .bind(turn.compaction.as_ref().map(Json))
        .execute(conn)
        .await?;
    Ok(result.rows_affected() > 0)
}
