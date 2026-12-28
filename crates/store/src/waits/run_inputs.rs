mod answers;
pub(crate) mod continuation;
mod expiry;
mod reads;
pub(super) mod rounds;

pub use answers::{Decided, answer};
pub use expiry::expire;
pub use reads::{application_detail, detail};
pub use rounds::Round;

use patina_contracts::v1::{InputRequest, Question, ServerQuestion};
use patina_contracts::{ApplicationId, RunId};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, query, query_scalar};
use uuid::Uuid;

use crate::StoreError;
use crate::gateway::GrantKey;
use crate::run::fence::RunFence;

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
        Some(true) => crate::waits::wakeup::wake(tx, app, run).await?,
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
