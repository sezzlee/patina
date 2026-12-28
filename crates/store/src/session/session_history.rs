use oi_kit_provider_types::conversation::message::{Message, MessageContentBlock, MessageMetadata};
use patina_contracts::{ApplicationId, RunId, SessionId};
use rmcp::model::{CallToolResult, ContentBlock, Role};
use serde_json::Value;
use sqlx::{
    AssertSqlSafe, FromRow, PgConnection, PgPool, query, query_as, query_scalar, types::Json,
};

use crate::{StoreError, run::fence::RunFence};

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

/// The worker reserves response slots for a whole batch before dispatch.
/// An outstanding slot has no result to omit, even on request rejection.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct PendingTool {
    pub index: usize,
    pub id: String,
    pub started: bool,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct PartialTurn {
    pub turn: HistoryTurn,
    pub pending: Vec<PendingTool>,
}

#[derive(Clone, Copy)]
pub enum Ending {
    Cancelled,
    Failed,
    RequestRejected,
    Expired,
}

/// The last completed assistant message proves the provider accepted its input.
/// Rebuild only its result slots, discarding the entire rejected suffix (including
/// any steering messages). Pending slots get their more precise outcome below.
fn finish_rejected(turn: &mut HistoryTurn) -> Result<(), StoreError> {
    let assistant = |item: &Value| item["message"]["role"] == "assistant";
    let last = turn
        .items
        .iter()
        .rposition(assistant)
        .ok_or(StoreError::LedgerInvariant)?;
    let suffix = turn.items.split_off(last + 1);
    if let Some(replay) = &mut turn.compaction {
        if let Some(index) = replay.iter().rposition(assistant) {
            replay.truncate(index + 1);
        } else {
            // A summary can absorb the entire exchange. The request suffix
            // was appended after summarizing and still matches the ledger.
            for item in suffix.iter().rev() {
                if replay.last() != Some(item) {
                    break;
                }
                replay.pop();
            }
        }
    }
    let blocks = turn.items[last]["message"]["content"]
        .as_array()
        .ok_or(StoreError::LedgerInvariant)?;
    let ids = blocks
        .iter()
        .filter(|block| block["type"] == "toolRequest")
        .map(|block| block["id"].as_str().ok_or(StoreError::LedgerInvariant));
    let original = suffix
        .first()
        .and_then(|item| item["message"]["content"].as_array())
        .map(Vec::as_slice)
        .unwrap_or_default();
    let results = omit_rejected_suffix(ids, original, &[])?;
    if !results.is_empty() {
        let mut response = Message::user();
        response.created = 0;
        let mut item = serde_json::json!({"version": 1, "message": response});
        item["message"]["content"] = Value::Array(results);
        if let Some(replay) = &mut turn.compaction
            && replay.last().is_some_and(assistant)
        {
            replay.push(item.clone());
        }
        turn.items.push(item);
    }
    Ok(())
}

/// Rebuild the last batch from its calls. Preserve explicit uncertainty and
/// the final notices for slots still pending when an interrupted run stopped.
fn omit_rejected_suffix<'a>(
    ids: impl Iterator<Item = Result<&'a str, StoreError>>,
    original: &[Value],
    pending: &[usize],
) -> Result<Vec<Value>, StoreError> {
    let mut results = Vec::new();
    for (index, id) in ids.enumerate() {
        let id = id?;
        if let Some(slot) = original.get(index)
            && slot["id"] == id
            && (pending.contains(&index)
                || slot["toolResult"]["value"]["_meta"]["patinaOutcome"] == "uncertain")
        {
            results.push(slot.clone());
            continue;
        }
        let result = CallToolResult::error(vec![ContentBlock::text(
            "Result omitted: the provider rejected the request that contained it.",
        )]);
        results.push(serde_json::to_value(MessageContentBlock::tool_response(
            id,
            Ok(result),
        ))?);
    }
    Ok(results)
}

fn interrupted(message: &Message) -> bool {
    message.role == Role::User
        && message
            .metadata
            .operation_note("patina", "interrupted")
            .is_some()
}

/// Retire candidates before the last successful or unmarked turn while the
/// original turn boundaries are still available. A later compaction can put
/// several interruptions and a new input into a single replay prefix.
pub fn retain_interrupted_tail(history: &mut [Vec<Message>]) {
    if let Some(last) = history
        .iter()
        .rposition(|turn| !turn.last().is_some_and(interrupted))
    {
        for message in history[..=last]
            .iter_mut()
            .flatten()
            .filter(|m| interrupted(m))
        {
            message
                .metadata
                .set_operation_note("patina", "interrupted", Value::Null);
        }
    }
}

/// A rejection cannot identify which of several consecutive interruptions
/// contributed the bad result. Replace all their unconfirmed batches together.
pub fn repair_interrupted_results(messages: &mut [Message]) -> Result<bool, StoreError> {
    let mut changed = false;
    for turn in messages.split_inclusive_mut(interrupted) {
        let Some((note, body)) = turn.split_last_mut() else {
            continue;
        };
        if !interrupted(note) {
            continue;
        }
        let Some(marker) = note
            .metadata
            .operation_note("patina", "interrupted")
            .filter(|m| m.is_array())
        else {
            continue;
        };
        let Some(last) = body.iter().rposition(|m| m.role == Role::Assistant) else {
            continue;
        };
        let (before, after) = body.split_at_mut(last + 1);
        let Some(response) = after
            .first_mut()
            .filter(|m| m.content.iter().any(|b| b.as_tool_response().is_some()))
        else {
            continue;
        };
        let ids = before[last]
            .content
            .iter()
            .filter_map(MessageContentBlock::as_tool_request)
            .map(|call| Ok(call.id.as_str()));
        let original = response
            .content
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<_>, _>>()?;
        let pending: Vec<usize> = serde_json::from_value(marker.clone())?;
        let results = omit_rejected_suffix(ids, &original, &pending)?;
        if results != original && !results.is_empty() {
            response.content = serde_json::from_value(Value::Array(results))?;
            changed = true;
        }
    }
    Ok(changed)
}

impl PartialTurn {
    /// A completed answer can still be superseded by a stop during export,
    /// anomaly checks or a wait for children. Keep earlier turns untouched.
    #[must_use]
    pub fn from_answer(turn: HistoryTurn) -> Self {
        Self::new(turn, Vec::new())
    }

    /// Remove this run's resource observations from both representations.
    /// Do not rewrite snapshots in the previously committed prefix.
    #[must_use]
    pub fn new(mut turn: HistoryTurn, pending: Vec<PendingTool>) -> Self {
        let mut observations = Vec::new();
        turn.items.retain_mut(|item| {
            let m = &item["message"];
            if m["role"] == "user"
                && m["metadata"]["userVisible"] == false
                && m["content"][0]["text"]
                    .as_str()
                    .is_some_and(|t| t.starts_with("Resources at decision. "))
            {
                observations.push(item.take());
                return false;
            }
            true
        });
        if !observations.is_empty()
            && let Some(replay) = &mut turn.compaction
        {
            replay.retain(|m| !observations.contains(m));
        }
        Self { turn, pending }
    }

    /// Use the committed status, since cancellation can supersede a failure.
    /// Synthetic timestamps stay deterministic across retries of the same payload.
    pub fn finish(mut self, ending: Ending) -> Result<HistoryTurn, StoreError> {
        let reason = match ending {
            Ending::Cancelled => "was cancelled",
            Ending::Failed | Ending::RequestRejected => "failed",
            Ending::Expired => "expired",
        };
        let mut note = Message::user()
            .with_text(format!(
                "This turn ended without an answer: the run {reason}."
            ))
            .with_metadata(MessageMetadata::agent_only());
        note.created = 0;
        // Operation notes stay off the wire. An array names the protected
        // slots in the last batch. Null means there is no batch to repair,
        // even if a model switch later removes an opaque-only assistant.
        let marker = if matches!(ending, Ending::RequestRejected) {
            finish_rejected(&mut self.turn)?;
            Value::Null
        } else if self
            .turn
            .items
            .iter()
            .rev()
            .take_while(|item| item["message"]["role"] != "assistant")
            .any(|item| item["message"]["content"][0]["type"] == "toolResponse")
        {
            let pending: Vec<_> = self.pending.iter().map(|call| call.index).collect();
            serde_json::json!(pending)
        } else {
            Value::Null
        };
        note.metadata
            .set_operation_note("patina", "interrupted", marker);
        let note = serde_json::json!({"version": 1, "message": note});
        for items in std::iter::once(&mut self.turn.items).chain(self.turn.compaction.iter_mut()) {
            for call in &self.pending {
                let text = if call.started {
                    "Outcome unknown: the run ended while this call was in progress.".to_owned()
                } else {
                    format!("Not run: the run {reason} before this call started.")
                };
                let result = CallToolResult::error(vec![ContentBlock::text(text)]);
                let slot = items
                    .last_mut()
                    .and_then(|item| item["message"]["content"].get_mut(call.index))
                    .ok_or(StoreError::LedgerInvariant)?;
                *slot =
                    serde_json::to_value(MessageContentBlock::tool_response(&call.id, Ok(result)))?;
            }
            items.push(note.clone());
        }
        Ok(self.turn)
    }

    /// The caller holds the run lock and has transitioned this fence to a wait.
    pub(crate) async fn stage(
        &self,
        conn: &mut PgConnection,
        run: RunFence,
    ) -> Result<(), StoreError> {
        let written = query("INSERT INTO run_partial_turn(application_id,run_id,fence,payload)
            SELECT application_id,id,fence,$5 FROM run
            WHERE (application_id,id,fence,session_id)=($1,$2,$3,$4)
            ON CONFLICT (application_id,run_id) DO UPDATE SET fence=excluded.fence,payload=excluded.payload")
            .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence)
            .bind(self.turn.session_id.0).bind(Json(self)).execute(conn).await?;
        if written.rows_affected() != 1 {
            return Err(StoreError::LedgerInvariant);
        }
        Ok(())
    }
}

pub(crate) async fn finish_wait(
    conn: &mut PgConnection,
    app: ApplicationId,
    id: RunId,
) -> Result<(), StoreError> {
    let saved = query_as::<_, (i32, Json<PartialTurn>, bool, bool)>(
        "DELETE FROM run_partial_turn p USING run r
         WHERE (p.application_id,p.run_id)=($1,$2)
           AND (r.application_id,r.id,r.fence)=(p.application_id,p.run_id,p.fence)
           AND r.status IN ('failed','cancelled')
         RETURNING p.fence,p.payload,r.status='cancelled',
            coalesce(r.failure_code IN ('limit_wait_expired','attention_expired'),false)",
    )
    .bind(app.0)
    .bind(id.0)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some((fence, Json(partial), cancelled, expired)) = saved {
        let ending = if cancelled {
            Ending::Cancelled
        } else if expired {
            Ending::Expired
        } else {
            Ending::Failed
        };
        let run = RunFence {
            application_id: app,
            run_id: id,
            fence,
        };
        let turn = partial.finish(ending)?;
        if !append_turn(conn, run, &turn).await? {
            return Err(StoreError::LedgerInvariant);
        }
    }
    Ok(())
}
