//! What an external MCP server asks a run's end user during a tool call, and their answers.
//! Only the run's own end user reads and answers an input, each input is decided once, and
//! its request and answer are sealed and cleared as soon as the worker has used them.

use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId,
    v1::{McpInputKind, McpInputOutcome},
};
use patina_tools::mcp::{Elicitation, ElicitationAnswer, valid_form_content};
use serde_json::json;
use sqlx::{FromRow, PgConnection, PgPool, query, query_as};
use uuid::Uuid;

use super::{GrantKey, writes};
use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
    sessions::ActorScope,
};

/// One round of requests from one server for one tool call.
#[derive(Clone, Copy)]
pub struct Round<'a> {
    pub tool_call_id: Uuid,
    pub server_id: Uuid,
    pub round: i16,
    pub requests: &'a [(String, Elicitation)],
}

pub enum InputsState {
    Waiting,
    /// Every input is decided; each answer under the server's key. Their contents are gone
    /// from the database once returned.
    Answered(Vec<(String, ElicitationAnswer)>),
    /// The run can no longer take answers.
    Closed,
}

pub struct InputDetail {
    pub id: Uuid,
    pub tool_call_id: Uuid,
    pub server: String,
    pub request: Elicitation,
    pub expires_at: DateTime<Utc>,
}

pub enum Decided {
    NotFound,
    Closed,
    /// The answer does not fit the request.
    Invalid,
    Recorded,
}

fn aad(app: ApplicationId, run: RunId, input: Uuid, part: &str) -> String {
    format!("patina/mcp/input-{part}/v1\n{}\n{}\n{input}", app.0, run.0)
}

fn kind(request: &Elicitation) -> McpInputKind {
    match request {
        Elicitation::Form { .. } => McpInputKind::Form,
        Elicitation::Url { .. } => McpInputKind::Url,
    }
}

fn kind_name(kind: McpInputKind) -> &'static str {
    match kind {
        McpInputKind::Form => "form",
        McpInputKind::Url => "url",
    }
}

/// Puts one round of requests to the end user, or `None` when the run cannot ask them:
/// approvals are not forwarded, or the run is no longer live. Each input lasts five minutes
/// or until the attempt's deadline, if sooner.
///
/// # Errors
/// Returns an error when the database fails or no sealing key is configured.
pub async fn open(
    pool: &PgPool,
    run: RunFence,
    round: Round<'_>,
) -> Result<Option<Vec<Uuid>>, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let ids = open_in(&mut tx, run, &round, false).await?;
    if ids.is_some() {
        tx.commit().await?;
    }
    Ok(ids)
}

/// Opens one round of inputs in the caller's transaction, for a running run or, with
/// `parked`, for one parked on the task that asks them.
pub(crate) async fn open_in(
    tx: &mut PgConnection,
    run: RunFence,
    round: &Round<'_>,
    parked: bool,
) -> Result<Option<Vec<Uuid>>, StoreError> {
    let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
    if !writes::forwards_tool_approvals(tx, run).await? {
        return Ok(None);
    }
    let mut ids = Vec::with_capacity(round.requests.len());
    for (request_key, request) in round.requests {
        let id = Uuid::now_v7();
        let sealed = key.seal(
            &serde_json::to_string(request)?,
            aad(run.application_id, run.run_id, id, "request").as_bytes(),
        )?;
        let kind = kind(request);
        let opened: Option<(String, DateTime<Utc>)> = query_as(
            "INSERT INTO run_mcp_input (application_id, run_id, fence, id, tool_call_id, server_id,
                                        round, request_key, kind, sealed_request, expires_at)
             SELECT r.application_id, r.id, r.fence, $4, $5, s.id, $7, $8, $9, $10,
                    LEAST(clock_timestamp() + interval '5 minutes',
                          COALESCE(r.execution_deadline_at, t.started_at + r.deadline_ms * interval '1 millisecond'),
                          (SELECT task.expires_at FROM run_mcp_task task
                            WHERE (task.application_id, task.run_id) = (r.application_id, r.id) AND $11))
             FROM run r
             JOIN attempt t ON (t.run_id, t.fence) = (r.id, r.fence)
             JOIN mcp_server s ON (s.application_id, s.id) = (r.application_id, $6)
             WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3) AND r.cancel_requested_at IS NULL
               AND CASE WHEN $11 THEN r.status = 'waiting_mcp_task'
                        AND EXISTS (SELECT FROM run_mcp_task task
                                     WHERE (task.application_id, task.run_id) = (r.application_id, r.id)
                                       AND task.phase = 'working'
                                       AND (task.expires_at IS NULL OR task.expires_at > clock_timestamp()))
                        ELSE r.status = 'running' AND r.lease_expires_at > clock_timestamp() END
               AND COALESCE(r.execution_deadline_at, t.started_at + r.deadline_ms * interval '1 millisecond') > clock_timestamp()
             RETURNING (SELECT name FROM mcp_server
                         WHERE (application_id, id) = ($1, $6)), expires_at",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(id)
        .bind(round.tool_call_id)
        .bind(round.server_id)
        .bind(round.round)
        .bind(request_key)
        .bind(kind_name(kind))
        .bind(sealed)
        .bind(parked)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((server, expires_at)) = opened else {
            return Ok(None);
        };
        writes::event(
            tx,
            run,
            "mcp.input.requested",
            json!({
                "inputId": id, "toolCallId": round.tool_call_id, "server": server, "kind": kind,
                "expiresAt": expires_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            }),
        )
        .await?;
        ids.push(id);
    }
    Ok(Some(ids))
}

#[derive(FromRow)]
struct InputRow {
    id: Uuid,
    request_key: String,
    kind: String,
    decision: Option<String>,
    sealed_answer: Option<String>,
    expired: bool,
}

/// Where a round's inputs stand. Expired inputs are recorded as such; once every input is
/// decided the answers are returned once and cleared.
///
/// # Errors
/// Returns an error when the database fails or an answer cannot be opened.
pub async fn state(pool: &PgPool, run: RunFence, ids: &[Uuid]) -> Result<InputsState, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let state = state_in(&mut tx, run, ids).await?;
    if !matches!(state, InputsState::Closed) {
        tx.commit().await?;
    }
    Ok(state)
}

/// Checks a round's inputs in the caller's transaction, which must already hold a lock on
/// `run`. Expired inputs are recorded as such; once every input is decided the answers are
/// returned once and cleared.
pub(crate) async fn state_in(
    tx: &mut PgConnection,
    run: RunFence,
    ids: &[Uuid],
) -> Result<InputsState, StoreError> {
    let rows: Vec<InputRow> = query_as(
        "SELECT i.id, i.request_key, i.kind, i.decision, i.sealed_answer,
                i.expires_at <= clock_timestamp() AS expired
         FROM run_mcp_input i
         JOIN run r ON (r.application_id, r.id, r.fence) = (i.application_id, i.run_id, i.fence)
         WHERE (i.application_id, i.run_id, i.fence) = ($1, $2, $3) AND i.id = ANY($4)
           AND i.used_at IS NULL
           AND ((r.status = 'running' AND r.lease_expires_at > clock_timestamp())
                OR r.status = 'waiting_mcp_task')
         ORDER BY i.id",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(ids)
    .fetch_all(&mut *tx)
    .await?;
    if rows.len() != ids.len() {
        return Ok(InputsState::Closed);
    }
    let mut waiting = false;
    for row in rows.iter().filter(|row| row.decision.is_none()) {
        if row.expired {
            record(tx, run, row.id, McpInputOutcome::Expired, None).await?;
        } else {
            waiting = true;
        }
    }
    if waiting {
        return Ok(InputsState::Waiting);
    }
    let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
    let mut answers = Vec::with_capacity(rows.len());
    for row in rows {
        let answer = match (row.decision.as_deref(), row.kind.as_str()) {
            (Some("accept"), "form") => {
                let sealed = row.sealed_answer.ok_or(StoreError::GatewaySecret)?;
                let content = key.open(
                    &sealed,
                    aad(run.application_id, run.run_id, row.id, "answer").as_bytes(),
                )?;
                ElicitationAnswer::Accept {
                    content: Some(serde_json::from_str(&content)?),
                }
            }
            (Some("accept"), _) => ElicitationAnswer::Accept { content: None },
            (Some("decline"), _) => ElicitationAnswer::Decline,
            _ => ElicitationAnswer::Cancel,
        };
        answers.push((row.request_key, answer));
    }
    query(
        "UPDATE run_mcp_input SET sealed_request = NULL, sealed_answer = NULL,
                used_at = clock_timestamp()
         WHERE (application_id, run_id, fence) = ($1, $2, $3) AND id = ANY($4)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(ids)
    .execute(&mut *tx)
    .await?;
    Ok(InputsState::Answered(answers))
}

async fn record(
    tx: &mut PgConnection,
    run: RunFence,
    input: Uuid,
    outcome: McpInputOutcome,
    sealed_answer: Option<String>,
) -> Result<(), StoreError> {
    let decision = serde_json::to_value(outcome)?;
    query(
        "UPDATE run_mcp_input SET decision = $5, decided_at = clock_timestamp(),
                sealed_answer = $6,
                sealed_request = CASE WHEN $5 = 'expired' THEN NULL ELSE sealed_request END
         WHERE (application_id, run_id, fence, id) = ($1, $2, $3, $4) AND decision IS NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(input)
    .bind(decision.as_str())
    .bind(sealed_answer)
    .execute(&mut *tx)
    .await?;
    writes::event(
        tx,
        run,
        "mcp.input.resolved",
        json!({"inputId": input, "decision": decision}),
    )
    .await
}

#[derive(FromRow)]
struct ScopedRow {
    fence: i32,
    tool_call_id: Uuid,
    server: String,
    sealed_request: Option<String>,
    decision: Option<String>,
    expires_at: DateTime<Utc>,
    expired: bool,
    live: bool,
}

async fn scoped(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
) -> Result<Option<ScopedRow>, StoreError> {
    Ok(query_as(
        "SELECT r.fence, i.tool_call_id, m.name AS server, i.sealed_request, i.decision,
                i.expires_at, i.expires_at <= clock_timestamp() AS expired,
                r.cancel_requested_at IS NULL AND r.fence = i.fence
                  AND ((r.status = 'running' AND r.lease_expires_at > clock_timestamp())
                       OR (r.status = 'waiting_mcp_task' AND EXISTS (
                           SELECT FROM run_mcp_task t
                            WHERE (t.application_id, t.run_id, t.tool_call_id)
                                = (r.application_id, r.id, i.tool_call_id)
                              AND t.phase = 'working'))) AS live
         FROM run r
         JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         JOIN run_mcp_input i ON (i.application_id, i.run_id) = (r.application_id, r.id)
         JOIN mcp_server m ON (m.application_id, m.id) = (i.application_id, i.server_id)
         WHERE (r.application_id, r.id, i.id, s.tenant_id, s.actor_id) = ($1, $2, $3, $4, $5)
           AND r.workflow_id IS NULL
         FOR NO KEY UPDATE OF r",
    )
    .bind(scope.application_id.0)
    .bind(run.0)
    .bind(input)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(tx)
    .await?)
}

fn open_request(
    key: &GrantKey,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
    sealed: &str,
) -> Result<Elicitation, StoreError> {
    let request = key.open(
        sealed,
        aad(scope.application_id, run, input, "request").as_bytes(),
    )?;
    Ok(serde_json::from_str(&request)?)
}

/// An input still waiting for the end user's answer, read only by the run's own end user.
///
/// # Errors
/// Returns an error when the database fails or the request cannot be opened.
pub async fn detail(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
) -> Result<Option<InputDetail>, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(row) = scoped(&mut tx, scope, run, input).await? else {
        return Ok(None);
    };
    let (Some(sealed), None, false, true) =
        (row.sealed_request, row.decision, row.expired, row.live)
    else {
        return Ok(None);
    };
    let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
    let request = open_request(&key, scope, run, input, &sealed)?;
    tx.commit().await?;
    Ok(Some(InputDetail {
        id: input,
        tool_call_id: row.tool_call_id,
        server: row.server,
        request,
        expires_at: row.expires_at,
    }))
}

/// Records the end user's answer to one input. A form's content must match its schema; a
/// page takes no content.
///
/// # Errors
/// Returns an error when the database fails or the request cannot be opened.
pub async fn decide(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
    answer: &ElicitationAnswer,
) -> Result<Decided, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(row) = scoped(&mut tx, scope, run, input).await? else {
        return Ok(Decided::NotFound);
    };
    let fence = RunFence {
        application_id: scope.application_id,
        run_id: run,
        fence: row.fence,
    };
    let (Some(sealed), None, true) = (row.sealed_request, &row.decision, row.live) else {
        return Ok(Decided::Closed);
    };
    if row.expired {
        record(&mut tx, fence, input, McpInputOutcome::Expired, None).await?;
        tx.commit().await?;
        return Ok(Decided::Closed);
    }
    let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
    let request = open_request(&key, scope, run, input, &sealed)?;
    let (outcome, sealed_answer) = match (answer, &request) {
        (
            ElicitationAnswer::Accept {
                content: Some(content),
            },
            Elicitation::Form { schema, .. },
        ) if valid_form_content(schema, content) => {
            let sealed = key.seal(
                &serde_json::to_string(content)?,
                aad(scope.application_id, run, input, "answer").as_bytes(),
            )?;
            (McpInputOutcome::Accept, Some(sealed))
        }
        (ElicitationAnswer::Accept { content: None }, Elicitation::Url { .. }) => {
            (McpInputOutcome::Accept, None)
        }
        (ElicitationAnswer::Accept { .. }, _) => return Ok(Decided::Invalid),
        (ElicitationAnswer::Decline, _) => (McpInputOutcome::Decline, None),
        (ElicitationAnswer::Cancel, _) => (McpInputOutcome::Cancel, None),
    };
    record(&mut tx, fence, input, outcome, sealed_answer).await?;
    tx.commit().await?;
    Ok(Decided::Recorded)
}
