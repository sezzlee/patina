// file-length-exemption: Input creation, answers and expiry use the same binding to resume the waiting call.
use crate::{
    StoreError,
    gateway::{GrantKey, external_writes, writes},
    run::fence::RunFence,
    session::sessions::ActorScope,
};
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId,
    v1::{
        AnswerRunInputRequest as Answer, AnswerSource, ChildInputOrigin, ExplicitAnswer,
        InputRequest, Question, QuestionAnswer, RunInputDetail, RunInputReceipt, ServerQuestion,
    },
};
use patina_tools::mcp::{Elicitation, ElicitationAnswer, valid_form_content};
use patina_tools::{InputResult, InputWait};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{AssertSqlSafe, FromRow, PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

fn key() -> Result<GrantKey, StoreError> {
    GrantKey::configured()?.ok_or(StoreError::GatewaySecret)
}

fn aad(app: ApplicationId, run: RunId, id: Uuid, purpose: &str) -> String {
    format!("patina/input/v1/{}/{}/{id}/{purpose}", app.0, run.0)
}

fn open<T: serde::de::DeserializeOwned>(
    run: RunFence,
    id: Uuid,
    part: &str,
    sealed: &str,
) -> Result<T, StoreError> {
    Ok(serde_json::from_str(&key()?.open(
        sealed,
        aad(run.application_id, run.run_id, id, part).as_bytes(),
    )?)?)
}

#[derive(Default)]
pub(crate) struct Binding {
    pub server: Option<Uuid>,
    pub consent: Option<[u8; 32]>,
}

pub(crate) async fn insert(
    tx: &mut PgConnection,
    run: RunFence,
    call: Uuid,
    round: i16,
    request_key: &str,
    request: &InputRequest,
    binding: Binding,
) -> Result<Uuid, StoreError> {
    let id = Uuid::now_v7();
    let text = serde_json::to_string(request)?;
    let sealed = key()?.seal(
        &text,
        aad(run.application_id, run.run_id, id, "request").as_bytes(),
    )?;
    let kind = match request {
        InputRequest::Agent {
            question: Question::Text { .. },
        } => "text",
        InputRequest::Agent {
            question: Question::Choice { .. },
        } => "choice",
        InputRequest::Gateway { .. } | InputRequest::ExternalMcpWrite { .. } => "approval",
        InputRequest::McpElicitation {
            request: ServerQuestion::Form { .. },
            ..
        } => "form",
        InputRequest::McpElicitation {
            request: ServerQuestion::Url { .. },
            ..
        } => "url",
    };
    let digest = binding
        .consent
        .unwrap_or_else(|| Sha256::digest(text.as_bytes()).into());
    query_scalar(
        "INSERT INTO run_input(application_id, run_id, id, tool_call_id, wait_generation,
                origin_attempt_id, origin_fence, source, kind, round, request_key, sealed_request,
                request_digest, server_id, expires_at)
         SELECT r.application_id, r.id, $4, $5, r.wait_generation, t.id, r.fence, $6, $7, $8, $9, $10,
                $11, $12, least(clock_timestamp() + r.input_wait_ms * interval '1 millisecond',
                    (SELECT least(e.wall_deadline_at, n.wall_deadline_at, owner.execution_deadline_at)
                     FROM execution_root e JOIN run owner
                       ON (owner.application_id,owner.execution_root_id)=(e.application_id,e.id)
                     JOIN execution_node n ON (n.application_id,n.root_id,n.id)=(e.application_id,e.id,owner.execution_node_id)
                     WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
                       AND $6='agent' AND owner.id<>r.id AND owner.id=question_owner(r.application_id,r.id)))
         FROM run r
         JOIN attempt t ON (t.run_id, t.fence) = (r.id, r.fence)
         WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3)
           AND r.cancel_requested_at IS NULL
         RETURNING id",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(id)
    .bind(call)
    .bind(json!(request)["source"].as_str())
    .bind(kind)
    .bind(round)
    .bind(request_key)
    .bind(sealed)
    .bind(digest.as_slice())
    .bind(binding.server)
    .fetch_one(tx)
    .await
    .map_err(Into::into)
}

pub(crate) async fn pause(
    tx: &mut PgConnection,
    run: RunFence,
    continuation: Option<&str>,
) -> Result<bool, StoreError> {
    let generation = Uuid::now_v7();
    let sealed = continuation
        .map(|body| {
            key()?.seal(
                body,
                aad(run.application_id, run.run_id, generation, "continuation").as_bytes(),
            )
        })
        .transpose()?;
    Ok(query(
        "UPDATE run
         SET wait_generation = $4, sealed_continuation = $5, paused_budget = coalesce(execution_deadline_at - statement_timestamp(), interval '0'),
                execution_deadline_at = NULL
         WHERE (application_id, id, fence) = ($1, $2, $3)
           AND cancel_requested_at IS NULL
           AND (execution_deadline_at IS NULL OR execution_deadline_at > statement_timestamp())
           AND paused_budget IS NULL
           AND (status = 'waiting_mcp_task' OR (status = 'running'
           AND lease_expires_at > clock_timestamp()))",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(generation)
    .bind(sealed)
    .execute(tx)
    .await?
    .rows_affected() == 1)
}

pub(crate) async fn gateway_waits(
    tx: &mut PgConnection,
    app: ApplicationId,
    root: Uuid,
) -> Result<Vec<(RunId, crate::ledger::Guard)>, StoreError> {
    let runs=query_scalar::<_,Uuid>(
        "SELECT r.id FROM run r WHERE (r.application_id,r.execution_root_id)=($1,$2)
           AND r.status='waiting_mcp_task' AND r.cancel_requested_at IS NULL AND r.gateway_fenced_token IS NOT NULL
           AND EXISTS(SELECT FROM run_input i WHERE (i.application_id,i.run_id,i.wait_generation)=
              (r.application_id,r.id,r.wait_generation) AND i.source='gateway' AND i.state='open')
         ORDER BY r.id")
        .bind(app.0).bind(root).fetch_all(&mut *tx).await?;
    let mut waits = Vec::with_capacity(runs.len());
    for id in runs {
        let run = RunId(id);
        let guard = crate::ledger::Guard::lock(tx, app, run)
            .await?
            .ok_or(StoreError::LedgerInvariant)?;
        waits.push((run, guard));
    }
    Ok(waits)
}

pub(crate) async fn revoke_gateway(
    tx: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
    guard: &crate::ledger::Guard,
) -> Result<bool, StoreError> {
    query(
        "UPDATE run_input SET state='closed',resolution='revoked'
           WHERE (application_id,run_id)=($1,$2) AND source='gateway' AND state='open'",
    )
    .bind(app.0)
    .bind(run.0)
    .execute(&mut *tx)
    .await?;
    ready(tx, app, run).await?;
    guard.sync_wait(tx, run, None).await
}

async fn ready(tx: &mut PgConnection, app: ApplicationId, run: RunId) -> Result<(), StoreError> {
    let agent: Option<bool> = query_scalar(
        "UPDATE run r
         SET execution_deadline_at = clock_timestamp() + paused_budget, paused_budget = NULL
         WHERE (application_id, id) = ($1, $2)
           AND status = 'waiting_mcp_task'
           AND paused_budget IS NOT NULL
           AND NOT EXISTS (
               SELECT FROM run_input i
               WHERE (i.application_id, i.run_id, i.wait_generation) =
                     (r.application_id, r.id, r.wait_generation) AND i.state = 'open'
           )
         RETURNING sealed_continuation IS NOT NULL",
    )
    .bind(app.0)
    .bind(run.0)
    .fetch_optional(&mut *tx)
    .await?;
    match agent {
        Some(true) => crate::waits::mcp_tasks::wake(tx, app, run).await?,
        Some(false) => {
            query(
                "UPDATE run_mcp_task
                 SET next_poll_at = clock_timestamp()
                 WHERE (application_id, run_id) = ($1, $2)
                   AND phase = 'working'",
            )
            .bind(app.0)
            .bind(run.0)
            .execute(tx)
            .await?;
        }
        None => {}
    }
    Ok(())
}

#[derive(FromRow)]
struct Row {
    asking_run: Uuid,
    application_only: bool,
    origin: Option<sqlx::types::Json<ChildInputOrigin>>,
    fence: i32,
    tool_call_id: Uuid,
    source: String,
    kind: String,
    state: String,
    created_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    sealed_request: String,
    sealed_answer: Option<String>,
    receipt: Option<Value>,
    live: bool,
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

fn public_receipt(value: Value, owner: RunId) -> Result<RunInputReceipt, StoreError> {
    let mut receipt: RunInputReceipt = serde_json::from_value(value)?;
    receipt.run_id = owner;
    Ok(receipt)
}

fn answer_source(kind: &str, answer: &Answer) -> Option<AnswerSource> {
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

fn valid_answer(question: &Question, value: &QuestionAnswer) -> bool {
    let valid_text =
        |text: &str| !text.trim().is_empty() && text.len() <= 16384 && !text.contains('\0');
    let Question::Choice {
        options,
        multiple,
        allow_other,
        ..
    } = question
    else {
        return matches!(value, QuestionAnswer::Single(text) if valid_text(text));
    };
    let valid_ids = |ids: &[String]| {
        !ids.is_empty()
            && (*multiple || ids.len() == 1)
            && ids.len() <= options.len()
            && ids.iter().enumerate().all(|(index, id)| {
                options.iter().any(|item| item.id == *id) && !ids[..index].contains(id)
            })
    };
    match value {
        QuestionAnswer::Single(id) => !*multiple && valid_ids(std::slice::from_ref(id)),
        QuestionAnswer::Multiple(ids) => *multiple && valid_ids(ids),
        QuestionAnswer::Explicit(ExplicitAnswer::Option { option_ids }) => valid_ids(option_ids),
        QuestionAnswer::Explicit(ExplicitAnswer::Custom { text }) => {
            *allow_other && valid_text(text)
        }
        QuestionAnswer::Explicit(ExplicitAnswer::Mixed { option_ids, text }) => {
            *multiple && *allow_other && valid_ids(option_ids) && valid_text(text)
        }
    }
}

fn valid(request: &InputRequest, answer: &Answer) -> bool {
    match (request, answer) {
        (_, Answer::Decline)
        | (InputRequest::Gateway { .. } | InputRequest::ExternalMcpWrite { .. }, Answer::Approve)
        | (InputRequest::ExternalMcpWrite { .. }, Answer::ApproveAlways)
        | (InputRequest::McpElicitation { .. }, Answer::Cancel)
        | (
            InputRequest::McpElicitation {
                request: ServerQuestion::Url { .. },
                ..
            },
            Answer::Accept { content: None },
        ) => true,
        (
            InputRequest::McpElicitation {
                request: ServerQuestion::Form { schema, .. },
                ..
            },
            Answer::Accept {
                content: Some(content),
            },
        ) => valid_form_content(schema, content),
        (InputRequest::Agent { question }, Answer::Answer { value }) => {
            valid_answer(question, value)
        }
        _ => false,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Decided {
    Recorded(RunInputReceipt),
    Invalid,
    Closed,
    NotFound,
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
    crate::waits::mcp_tasks::lock_input_workflow(tx, scope.application_id, run).await?;
    query("SELECT FROM run WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
        .bind(scope.application_id.0)
        .bind(run.0)
        .execute(&mut *tx)
        .await?;
    Ok(ledger)
}

async fn locked_input(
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

async fn input_allowed(
    tx: &mut PgConnection,
    fence: RunFence,
    input: Uuid,
    request: &InputRequest,
    answer: &Answer,
    confirmed: Option<&crate::gateway::LiveGateway>,
) -> Result<bool, StoreError> {
    if matches!(request, InputRequest::Agent { .. }) {
        return Ok(true);
    }
    if !writes::forwards_tool_approvals(tx, fence).await? {
        return Ok(false);
    }
    match request {
        InputRequest::ExternalMcpWrite { .. } => {
            external_writes::input_open(tx, fence, input).await
        }
        InputRequest::Gateway { .. } => Ok(writes::input_open(
            tx,
            fence,
            input,
            matches!(answer, Answer::Approve),
            confirmed,
        )
        .await?
        .is_some()),
        _ => Ok(true),
    }
}

pub async fn answer(
    pool: &PgPool,
    scope: ActorScope<'_>,
    owner: RunId,
    input: Uuid,
    answer: &Answer,
) -> Result<Decided, StoreError> {
    let confirmed = if matches!(answer, Answer::Approve) {
        Box::pin(crate::gateway::confirm_approval(pool, scope, owner, input)).await
    } else {
        Ok(None)
    };
    let mut tx = pool.begin().await?;
    let Some((row, ledger)) = locked_input(&mut tx, scope, owner, input).await? else {
        return Ok(Decided::NotFound);
    };
    let run = RunId(row.asking_run);
    let fence = RunFence {
        application_id: scope.application_id,
        run_id: run,
        fence: row.fence,
    };
    if let Some(sealed) = row.sealed_answer {
        return if open::<Answer>(fence, input, "answer", &sealed)? == *answer {
            Ok(Decided::Recorded(public_receipt(
                row.receipt.ok_or(StoreError::InvalidPolicy)?,
                owner,
            )?))
        } else {
            Ok(Decided::Closed)
        };
    }
    if row.state != "open" || !row.live {
        return Ok(Decided::Closed);
    }
    let request: InputRequest = open(fence, input, "request", &row.sealed_request)?;
    if !valid(&request, answer) {
        return Ok(Decided::Invalid);
    }
    let expired =
        row.application_only && expire_due(&mut tx, scope.application_id, run, Some(input)).await?;
    let revoked = !expired
        && !input_allowed(&mut tx, fence, input, &request, answer, confirmed?.as_ref()).await?;
    if revoked {
        query(
            "UPDATE run_input
             SET state = 'closed', resolution = 'revoked'
             WHERE (application_id, run_id) = ($1, $2) AND state = 'open'
               AND wait_generation = (SELECT wait_generation FROM run_input
                                      WHERE (application_id, run_id, id) = ($1, $2, $3))",
        )
        .bind(scope.application_id.0)
        .bind(run.0)
        .bind(input)
        .execute(&mut *tx)
        .await?;
    }
    if revoked || expired {
        ready(&mut tx, scope.application_id, run).await?;
        if let Some(guard) = ledger
            && !guard.sync_wait(&mut tx, run, None).await?
        {
            return Ok(Decided::Closed);
        }
        tx.commit().await?;
        return Ok(Decided::Closed);
    }
    let body = serde_json::to_string(&json!(answer))?;
    let sealed = key()?.seal(
        &body,
        aad(scope.application_id, run, input, "answer").as_bytes(),
    )?;
    let receipt: Value = query_scalar(
        "UPDATE run_input
         SET state = 'answered', resolution = $4, sealed_answer = $5, answer_digest = $6
         WHERE (application_id, run_id, id) = ($1, $2, $3)
           AND state = 'open'
         RETURNING receipt",
    )
    .bind(scope.application_id.0)
    .bind(run.0)
    .bind(input)
    .bind(json!(answer)["action"].as_str())
    .bind(sealed)
    .bind(Sha256::digest(body).to_vec())
    .fetch_one(&mut *tx)
    .await?;
    let recorded = receipt["state"] == "answered";
    if recorded && matches!(answer, Answer::ApproveAlways) {
        external_writes::always_allow(&mut tx, fence, input).await?;
    }
    ready(&mut tx, scope.application_id, run).await?;
    if let Some(guard) = ledger
        && !guard.sync_wait(&mut tx, run, None).await?
    {
        return Ok(Decided::Closed);
    }
    tx.commit().await?;
    if recorded {
        Ok(Decided::Recorded(public_receipt(receipt, owner)?))
    } else {
        Ok(Decided::Closed)
    }
}

#[derive(Clone, Copy)]
pub struct Round<'a> {
    pub tool_call_id: Uuid,
    pub server_id: Uuid,
    pub round: i16,
    pub requests: &'a [(String, Elicitation)],
}

pub(crate) async fn open_in(
    tx: &mut PgConnection,
    run: RunFence,
    round: &Round<'_>,
    remote: bool,
) -> Result<bool, StoreError> {
    if !writes::forwards_tool_approvals(tx, run).await? || round.requests.is_empty() {
        return Ok(false);
    }
    let server: Option<String> = query_scalar(
        "SELECT name FROM mcp_server WHERE (application_id,id)=($1,$2) AND enabled FOR SHARE",
    )
    .bind(run.application_id.0)
    .bind(round.server_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(server) = server else {
        return Ok(false);
    };
    if remote && !pause(tx, run, None).await? {
        return Ok(false);
    }
    for (label, item) in round.requests {
        let request = match item.clone() {
            Elicitation::Form { message, schema } => ServerQuestion::Form { message, schema },
            Elicitation::Url {
                message,
                url,
                elicitation_id,
            } => ServerQuestion::Url {
                message,
                url,
                elicitation_id,
            },
        };
        insert(
            tx,
            run,
            round.tool_call_id,
            round.round,
            label,
            &InputRequest::McpElicitation {
                server: server.clone(),
                request,
            },
            Binding {
                server: Some(round.server_id),
                consent: None,
            },
        )
        .await?;
    }
    Ok(true)
}

pub(crate) async fn elicitation_answers(
    tx: &mut PgConnection,
    run: RunFence,
    generation: Uuid,
) -> Result<Vec<(String, ElicitationAnswer)>, StoreError> {
    let rows: Vec<(Uuid, String, String, Option<String>)> = query_as(
        "SELECT id, request_key, state, sealed_answer
         FROM run_input
         WHERE (application_id, run_id, wait_generation) = ($1, $2, $3)
           AND source = 'mcp_elicitation'
         ORDER BY id",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(generation)
    .fetch_all(&mut *tx)
    .await?;
    if rows.is_empty() {
        return Err(StoreError::InvalidPolicy);
    }
    let forward = !rows.iter().any(|row| row.2 == "closed")
        && writes::forwards_tool_approvals(tx, run).await?;
    let mut answers = Vec::new();
    for (id, label, state, sealed) in rows {
        if !matches!(state.as_str(), "answered" | "expired" | "closed") {
            return Err(StoreError::InvalidPolicy);
        }
        let answer = sealed
            .filter(|_| forward)
            .map(|body| open::<Answer>(run, id, "answer", &body))
            .transpose()?;
        answers.push((
            label,
            match answer {
                Some(Answer::Accept { content }) => ElicitationAnswer::Accept { content },
                Some(Answer::Decline) => ElicitationAnswer::Decline,
                _ => ElicitationAnswer::Cancel,
            },
        ));
    }
    Ok(answers)
}

#[derive(serde::Serialize, serde::Deserialize)]
enum ContinuationV1 {
    Questions,
    Write,
    Elicitation {
        server: Uuid,
        grant: Option<i32>,
        definition: [u8; 32],
        round: i16,
        state: Option<String>,
        operation: Option<Uuid>,
    },
}

pub(crate) async fn store_catalog_arguments(
    tx: &mut PgConnection,
    run: RunFence,
    id: Uuid,
    value: &Value,
    arguments: &[u8; 32],
) -> Result<(), StoreError> {
    let text = serde_json::to_string(value)?;
    if !value.is_object() || Sha256::digest(text.as_bytes()).as_slice() != arguments {
        return Err(StoreError::LedgerInvariant);
    }
    let sealed = key()?.seal(
        &text,
        aad(run.application_id, run.run_id, id, "catalog").as_bytes(),
    )?;
    query("INSERT INTO gateway_approval_arguments (application_id,run_id,input_id,sealed_arguments) VALUES($1,$2,$3,$4)")
                    .bind(run.application_id.0).bind(run.run_id.0).bind(id).bind(sealed).execute(tx).await?;
    Ok(())
}

fn continuation(wait: &InputWait) -> ContinuationV1 {
    match wait {
        InputWait::Questions(_) => ContinuationV1::Questions,
        InputWait::Write { .. } => ContinuationV1::Write,
        InputWait::Elicitation {
            server,
            grant,
            definition,
            round,
            asked,
            operation,
        } => ContinuationV1::Elicitation {
            server: *server,
            grant: *grant,
            definition: *definition,
            round: *round,
            state: asked.state.clone(),
            operation: *operation,
        },
    }
}

pub(crate) async fn prepare(
    tx: &mut PgConnection,
    run: RunFence,
    call: Uuid,
    wait: &InputWait,
) -> Result<bool, StoreError> {
    let continuation = continuation(wait);
    if !pause(tx, run, Some(&serde_json::to_string(&continuation)?)).await? {
        return Ok(false);
    }
    match wait {
        InputWait::Questions(questions) => {
            if !(1..=4).contains(&questions.len()) {
                return Ok(false);
            }
            for (index, question) in questions.iter().enumerate() {
                insert(
                    tx,
                    run,
                    call,
                    1,
                    &index.to_string(),
                    &InputRequest::Agent {
                        question: question.clone(),
                    },
                    Binding::default(),
                )
                .await?;
            }
            Ok(true)
        }
        InputWait::Write {
            server,
            name,
            arguments,
            catalog_arguments,
            summary,
        } => {
            let pending = if let Some((server_id, definition)) = server {
                external_writes::prepare(
                    tx,
                    run,
                    external_writes::ExternalWrite {
                        server_id: *server_id,
                        definition_sha256: *definition,
                        tool_call_id: call,
                        tool_name: name,
                        arguments_sha256: *arguments,
                    },
                    summary,
                )
                .await?
            } else {
                writes::prepare(
                    tx,
                    run,
                    writes::WriteRequest {
                        tool_call_id: call,
                        tool_name: name,
                        arguments_sha256: *arguments,
                    },
                    summary,
                    catalog_arguments.as_ref(),
                )
                .await?
            };
            Ok(pending.is_some())
        }
        InputWait::Elicitation {
            server,
            round,
            asked,
            ..
        } => {
            open_in(
                tx,
                run,
                &Round {
                    tool_call_id: call,
                    server_id: *server,
                    round: *round,
                    requests: &asked.requests,
                },
                false,
            )
            .await
        }
    }
}

#[derive(FromRow)]
struct ResolvedInput {
    id: Uuid,
    tool_call_id: Uuid,
    kind: String,
    resolution: String,
    sealed_answer: Option<String>,
}

fn question_result(run: RunFence, input: &ResolvedInput) -> Result<Value, StoreError> {
    let Some(sealed) = &input.sealed_answer else {
        return Ok(json!({"action":"no_answer"}));
    };
    let answer: Answer = open(run, input.id, "answer", sealed)?;
    let mut result = serde_json::to_value(&answer)?;
    if let Some(source) = answer_source(&input.kind, &answer) {
        result["source"] = json!(source);
    }
    Ok(result)
}

pub(crate) async fn consume(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Option<(Uuid, Option<Uuid>, InputResult)>, StoreError> {
    let wait: Option<(Uuid, String)> = query_as(
        "SELECT wait_generation, sealed_continuation
         FROM run
         WHERE (application_id, id, fence) = ($1, $2, $3)
           AND status = 'running'
           AND lease_expires_at > clock_timestamp()
           AND cancel_requested_at IS NULL
           AND sealed_continuation IS NOT NULL
           AND paused_budget IS NULL FOR NO KEY UPDATE",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((generation, sealed)) = wait else {
        return Ok(None);
    };
    let rows: Vec<ResolvedInput> = query_as(
        "SELECT id, tool_call_id, kind, resolution, sealed_answer
         FROM run_input
         WHERE (application_id, run_id, wait_generation) = ($1, $2, $3)
         ORDER BY request_key",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(generation)
    .fetch_all(&mut *tx)
    .await?;
    let first = rows.first().ok_or(StoreError::InvalidPolicy)?;
    let (operation, result) =
        match open::<ContinuationV1>(run, generation, "continuation", &sealed)? {
            ContinuationV1::Questions => {
                let answers = rows
                    .iter()
                    .map(|input| question_result(run, input))
                    .collect::<Result<_, _>>()?;
                (None, InputResult::Questions { answers })
            }
            ContinuationV1::Write => {
                let (operation, pending): (Uuid, bool) = query_as(
                    "SELECT id, server_id IS NOT NULL OR state='pending' FROM gateway_operation
                     WHERE (application_id, run_id, input_id) = ($1, $2, $3)",
                )
                .bind(run.application_id.0)
                .bind(run.run_id.0)
                .bind(first.id)
                .fetch_one(&mut *tx)
                .await?;
                (
                    None,
                    InputResult::Write {
                        operation,
                        input: first.id,
                        approved: pending
                            && matches!(first.resolution.as_str(), "approve" | "approve_always"),
                    },
                )
            }
            ContinuationV1::Elicitation {
                server,
                grant,
                definition,
                round,
                state,
                operation,
            } => {
                let answers = elicitation_answers(tx, run, generation).await?;
                (
                    operation,
                    InputResult::Elicitation {
                        server,
                        grant,
                        definition,
                        round,
                        state,
                        answers: answers.into_iter().collect(),
                    },
                )
            }
        };
    query(
        "UPDATE run
         SET sealed_continuation = NULL, wait_generation = NULL
         WHERE (application_id, id, fence) = ($1, $2, $3)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .execute(tx)
    .await?;
    Ok(Some((first.tool_call_id, operation, result)))
}

async fn expire_due(
    tx: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
    input: Option<Uuid>,
) -> Result<bool, StoreError> {
    let changed = query(
        "UPDATE run_input SET state='expired',resolution='expired'
         WHERE (application_id,run_id)=($1,$2) AND ($3::uuid IS NULL OR id=$3)
           AND state='open' AND expires_at<=clock_timestamp()",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(input)
    .execute(tx)
    .await?;
    Ok(changed.rows_affected() > 0)
}

pub async fn expire(pool: &PgPool, app: Option<ApplicationId>) -> Result<(), StoreError> {
    let due:Vec<(Uuid,Uuid)>=query_as("SELECT DISTINCT r.application_id,r.id FROM run_input i JOIN run r
         ON (r.application_id,r.id,r.wait_generation)=(i.application_id,i.run_id,i.wait_generation)
         WHERE ($1::uuid IS NULL OR r.application_id=$1) AND r.execution_node_id IS NOT NULL AND EXISTS (SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id) AND e.ledger_format=2)
           AND r.status='waiting_mcp_task' AND i.state='open' AND i.expires_at<=statement_timestamp()
         ORDER BY r.application_id,r.id LIMIT 100")
        .bind(app.map(|a|a.0)).fetch_all(pool).await?;
    for (app, id) in due {
        let mut tx = pool.begin().await?;
        let Some(guard) =
            crate::ledger::Guard::lock(&mut tx, ApplicationId(app), RunId(id)).await?
        else {
            continue;
        };
        guard.lock_split_runs(&mut tx).await?;
        crate::waits::mcp_tasks::lock_input_workflow(&mut tx, ApplicationId(app), RunId(id))
            .await?;
        query("SELECT FROM run WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
            .bind(app)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        if expire_due(&mut tx, ApplicationId(app), RunId(id), None).await? {
            ready(&mut tx, ApplicationId(app), RunId(id)).await?;
            if guard.sync_wait(&mut tx, RunId(id), None).await? {
                tx.commit().await?;
            }
        }
    }
    Ok(())
}
