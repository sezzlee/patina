use chrono::{DateTime, Utc};
use patina_contracts::RunId;
use patina_contracts::v1::{
    AnswerRunInputRequest as Answer, AnswerSource, ChildInputOrigin, ExplicitAnswer,
    QuestionAnswer, RunInputDetail, RunInputReceipt,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{AssertSqlSafe, FromRow, PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::open;
use crate::StoreError;
use crate::access::scope::ActorScope;
use crate::gateway::writes;
use crate::run::fence::RunFence;

#[derive(FromRow)]
pub(super) struct Row {
    pub(super) asking_run: Uuid,
    pub(super) application_only: bool,
    origin: Option<sqlx::types::Json<ChildInputOrigin>>,
    pub(super) fence: i32,
    tool_call_id: Uuid,
    source: String,
    kind: String,
    pub(super) state: String,
    created_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    pub(super) sealed_request: String,
    pub(super) sealed_answer: Option<String>,
    pub(super) receipt: Option<Value>,
    pub(super) live: bool,
}

async fn scoped(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
    lock: bool,
) -> Result<Option<Row>, StoreError> {
    let sql = format!(
        "SELECT route.asking_run, route.origin,
                r.user_catalog_digest IS NOT NULL AND i.source='gateway' AS application_only, r.fence, i.tool_call_id, i.source, i.kind, i.state, i.created_at, i.expires_at,
                i.sealed_request, i.sealed_answer, i.receipt,
                r.status = 'waiting_mcp_task' AND r.cancel_requested_at IS NULL
                AND r.wait_generation IS NOT NULL AND r.wait_generation = i.wait_generation
                AND owner.cancel_requested_at IS NULL
                AND (owner.workflow_id IS NULL OR (v.status = 'running' AND w.status = 'running'
                     AND w.cancel_requested_at IS NULL AND NOT workflow_cancel_pending(w.application_id,w.id))) AS live
         FROM run owner
         JOIN session s ON (s.application_id,s.id)=(owner.application_id,owner.session_id)
         JOIN visible_run_inputs($1,$2,$3) route ON true
         JOIN run r ON (r.application_id,r.id)=($1,route.asking_run)
         JOIN run_input i ON (i.application_id,i.run_id,i.id)=($1,r.id,route.input_id)
         LEFT JOIN workflow w ON (w.application_id, w.id, w.tenant_id, w.actor_id) =
                                 ($1, owner.workflow_id, s.tenant_id, s.actor_id)
         LEFT JOIN workflow_invocation v ON (v.application_id, v.workflow_id, v.run_id) =
                                            (w.application_id, w.id, owner.id)
         WHERE (owner.application_id,owner.id,s.tenant_id,s.actor_id)=($1,$2,$4,$5)
           AND (owner.workflow_id IS NULL OR v.run_id IS NOT NULL) {}",
        if lock { "FOR UPDATE OF i" } else { "" }
    );
    Ok(query_as(AssertSqlSafe(sql))
        .bind(scope.application_id.0)
        .bind(run.0)
        .bind(input)
        .bind(scope.tenant_id)
        .bind(scope.actor_id)
        .fetch_optional(tx)
        .await?)
}

async fn lock_for_answer(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
) -> Result<Option<crate::ledger::Guard>, StoreError> {
    query("SELECT id FROM application WHERE id = $1 FOR SHARE")
        .bind(scope.application_id.0)
        .execute(&mut *tx)
        .await?;
    let ledger = crate::ledger::Guard::lock(tx, scope.application_id, run).await?;
    if let Some(guard) = &ledger {
        guard.lock_split_runs(tx).await?;
    }
    query(
        "SELECT s.id FROM run_input i
         JOIN mcp_server s ON (s.application_id, s.id) = (i.application_id, i.server_id)
         WHERE (i.application_id, i.run_id, i.id) = ($1, $2, $3)
         FOR SHARE OF s",
    )
    .bind(scope.application_id.0)
    .bind(run.0)
    .bind(input)
    .execute(&mut *tx)
    .await?;
    crate::waits::parking::lock_input_workflow(tx, scope.application_id, run).await?;
    query("SELECT FROM run WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
        .bind(scope.application_id.0)
        .bind(run.0)
        .execute(&mut *tx)
        .await?;
    Ok(ledger)
}

pub(super) async fn locked_input(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    owner: RunId,
    input: Uuid,
) -> Result<Option<(Row, Option<crate::ledger::Guard>)>, StoreError> {
    // Resolve before taking locks so the guard covers the asking node's full
    // lineage. Recheck the route and generation under the input lock.
    let Some(asking) = query_scalar(
        "SELECT v.asking_run FROM visible_run_inputs($1,$2,$3) v
         JOIN run r ON (r.application_id,r.id)=($1,$2)
         JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
         WHERE (s.tenant_id,s.actor_id)=($4,$5)",
    )
    .bind(scope.application_id.0)
    .bind(owner.0)
    .bind(input)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(None);
    };
    let run = RunId(asking);
    let ledger = lock_for_answer(tx, scope, run, input).await?;
    let Some(row) = scoped(tx, scope, owner, input, true).await? else {
        return Ok(None);
    };
    if row.asking_run != asking || (owner != run && ledger.is_none()) {
        return Ok(None);
    }
    Ok(Some((row, ledger)))
}

pub async fn detail(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
) -> Result<Option<RunInputDetail>, StoreError> {
    let mut conn = pool.acquire().await?;
    let Some(row) = scoped(&mut conn, scope, run, input, false).await? else {
        return Ok(None);
    };
    let fence = RunFence {
        application_id: scope.application_id,
        run_id: RunId(row.asking_run),
        fence: row.fence,
    };
    let answer = row
        .sealed_answer
        .map(|sealed| open(fence, input, "answer", &sealed))
        .transpose()?;
    Ok(Some(RunInputDetail {
        application_only: row.application_only.then_some(true),
        catalog_approval: None,
        origin: row.origin.map(|origin| origin.0),
        input_id: input,
        run_id: run,
        tool_call_id: row.tool_call_id,
        source: serde_json::from_value(json!(row.source))?,
        kind: serde_json::from_value(json!(row.kind))?,
        state: serde_json::from_value(json!(row.state))?,
        created_at: row.created_at.to_rfc3339(),
        expires_at: row.expires_at.to_rfc3339(),
        request: open(fence, input, "request", &row.sealed_request)?,
        answer_source: answer.as_ref().and_then(|a| answer_source(&row.kind, a)),
        answer,
        receipt: row
            .receipt
            .map(|value| public_receipt(value, run))
            .transpose()?,
    }))
}

/// Operator reads stop at `detail()`. Never attach private fields there, even
/// when the caller derived the correct actor from an operator run record.
pub async fn application_detail(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
) -> Result<Option<RunInputDetail>, StoreError> {
    let Some(mut detail) = detail(pool, scope, run, input).await? else {
        return Ok(None);
    };
    if detail.application_only == Some(true)
        && detail.state == patina_contracts::v1::InputState::Open
    {
        detail.catalog_approval = Box::pin(catalog_approval(pool, scope, run, input)).await?;
    }
    Ok(Some(detail))
}

async fn catalog_approval(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
) -> Result<Option<patina_contracts::v1::CatalogApproval>, StoreError> {
    let Some(confirmed) = crate::gateway::confirm_approval(pool, scope, run, input).await? else {
        return Ok(None);
    };
    let mut tx = pool.begin().await?;
    let Some((row, _)) = locked_input(&mut tx, scope, run, input).await? else {
        return Ok(None);
    };
    let fence = RunFence {
        application_id: scope.application_id,
        run_id: run,
        fence: row.fence,
    };
    if !row.live || row.asking_run != run.0 || row.state != "open" || !row.application_only {
        return Ok(None);
    }
    let Some(writes::CheckedInput {
        tool: Some(bound),
        hash,
        sealed: Some(sealed),
    }) = writes::input_open(&mut tx, fence, input, true, Some(&confirmed)).await?
    else {
        return Ok(None);
    };
    let value: Value = open(fence, input, "catalog", &sealed)?;
    if Sha256::digest(serde_json::to_vec(&value)?).as_slice() != hash {
        return Err(StoreError::LedgerInvariant);
    }
    Ok(Some(patina_contracts::v1::CatalogApproval {
        tool: bound.tool.name,
        source_id: bound.tool.source_id,
        connection_id: bound.tool.connection_id,
        authorization_revision: bound.tool.authorization_revision,
        definition_digest: bound.digest,
        arguments: serde_json::from_value(value)?,
    }))
}

pub(super) fn public_receipt(value: Value, owner: RunId) -> Result<RunInputReceipt, StoreError> {
    let mut receipt: RunInputReceipt = serde_json::from_value(value)?;
    receipt.run_id = owner;
    Ok(receipt)
}

pub(super) fn answer_source(kind: &str, answer: &Answer) -> Option<AnswerSource> {
    let Answer::Answer { value } = answer else {
        return None;
    };
    Some(match value {
        QuestionAnswer::Single(_) if kind == "text" => AnswerSource::Text,
        QuestionAnswer::Single(_)
        | QuestionAnswer::Multiple(_)
        | QuestionAnswer::Explicit(ExplicitAnswer::Option { .. }) => AnswerSource::Option,
        QuestionAnswer::Explicit(ExplicitAnswer::Custom { .. }) => AnswerSource::Custom,
        QuestionAnswer::Explicit(ExplicitAnswer::Mixed { .. }) => AnswerSource::Mixed,
    })
}
