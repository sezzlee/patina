use chrono::{DateTime, Utc};
use patina_contracts::{
    RunId,
    v1::{RunMessageReceipt, SendRunMessageRequest},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    access::scope::ActorScope,
    run::fence::{RunFence, lock_run_fence},
    run::run_steps::{AppendStep, StepKind, append_locked},
};

pub enum EnqueueOutcome {
    Accepted(RunMessageReceipt),
    Replayed(RunMessageReceipt),
    NotFound,
    Closed,
    Full,
    IdempotencyConflict,
    InvalidText,
}

#[derive(sqlx::FromRow)]
struct Receipt {
    id: Uuid,
    sequence: i32,
    accepted_at: DateTime<Utc>,
    request_digest: Vec<u8>,
}

impl Receipt {
    fn response(self, run_id: RunId) -> RunMessageReceipt {
        RunMessageReceipt {
            run_id,
            message_id: self.id.into(),
            sequence: self.sequence,
            accepted_at: self
                .accepted_at
                .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
        }
    }
}

pub async fn enqueue(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run_id: RunId,
    key: &str,
    request: &SendRunMessageRequest,
) -> Result<EnqueueOutcome, StoreError> {
    if !request.is_valid() {
        return Ok(EnqueueOutcome::InvalidText);
    }
    let app = scope.application_id.0;
    let mut tx = pool.begin().await?;
    let open = query_scalar::<_, bool>(
        "SELECT s.gateway_target IS NULL AND r.status IN ('queued','running','waiting_mcp_task') AND r.cancel_requested_at IS NULL
             AND r.messages_closed_at IS NULL AND NOT r.ledger_unresumable
         FROM run r JOIN session s ON (s.application_id,s.id) = (r.application_id,r.session_id)
         LEFT JOIN profile_revision p ON (p.profile_id,p.revision) = (s.profile_id,s.profile_revision)
         WHERE (r.application_id,r.id) = ($1,$2) AND s.tenant_id = $3 AND s.actor_id = $4 AND s.split_owner_node_id IS NULL
           AND NOT EXISTS (SELECT FROM team_member m WHERE (m.application_id,m.session_id)=(s.application_id,s.id) AND m.revoked)
           AND (s.gateway_target IS NOT NULL OR (r.workflow_id IS NULL AND s.workflow_id IS NULL
                AND p.adapter = 'patina' AND p.adapter_kind = 'agent'))
         FOR NO KEY UPDATE OF r",
    )
    .bind(app)
    .bind(run_id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(&mut *tx)
    .await?;
    match open {
        None => return Ok(EnqueueOutcome::NotFound),
        Some(false) => return Ok(EnqueueOutcome::Closed),
        Some(true) => {}
    }
    let digest = Sha256::new()
        .chain_update(b"patina.run-message.v1\0")
        .chain_update(request.text.as_bytes())
        .finalize();
    if let Some(row) = query_as::<_, Receipt>(
        "SELECT id, sequence, accepted_at, request_digest FROM run_message
         WHERE (application_id,run_id) = ($1,$2) AND sender_kind = 'application'
           AND sender_id = $1 AND idempotency_key = $3",
    )
    .bind(app)
    .bind(run_id.0)
    .bind(key)
    .fetch_optional(&mut *tx)
    .await?
    {
        return Ok(if row.request_digest == digest[..] {
            EnqueueOutcome::Replayed(row.response(run_id))
        } else {
            EnqueueOutcome::IdempotencyConflict
        });
    }
    let row = query_as::<_, Receipt>(
        "WITH accepted AS (
            INSERT INTO run_message (application_id,run_id,id,sequence,sender_kind,sender_id,idempotency_key,request_digest,body)
            SELECT $1,$2,$3, (SELECT coalesce(max(sequence),0)+1 FROM run_message WHERE (application_id,run_id) = ($1,$2)),
                   'application',$1,$4,$5,$6::text
            FROM run_message WHERE (application_id,run_id) = ($1,$2) AND applied_at IS NULL
            HAVING count(*) < 16 AND coalesce(sum(octet_length(body)),0) + octet_length($6::text) <= 131072
            RETURNING id, sequence, accepted_at, request_digest
         ), advanced AS (
            UPDATE run SET last_event_seq = last_event_seq + 1
            WHERE (application_id,id) = ($1,$2) AND EXISTS (SELECT FROM accepted) RETURNING last_event_seq
         ), emitted AS (
            INSERT INTO run_event (application_id,run_id,seq,type,payload)
            SELECT $1,$2,last_event_seq,'message.queued',jsonb_build_object('messageId',id,'sequence',sequence)
            FROM accepted CROSS JOIN advanced
         ) SELECT * FROM accepted",
    )
    .bind(app)
    .bind(run_id.0)
    .bind(Uuid::now_v7())
    .bind(key)
    .bind(&digest[..])
    .bind(&request.text)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(row.map_or(EnqueueOutcome::Full, |row| {
        EnqueueOutcome::Accepted(row.response(run_id))
    }))
}

#[derive(sqlx::FromRow, serde::Serialize)]
pub struct PendingMessage {
    pub id: Uuid,
    pub sequence: i32,
    #[serde(skip)]
    pub body: String,
    #[serde(skip)]
    pub from_agent: bool,
}

pub async fn pending(pool: &PgPool, run: RunFence) -> Result<Vec<PendingMessage>, StoreError> {
    Ok(query_as(
        "SELECT m.id, m.sequence, m.body, m.sender_kind='agent' AS from_agent FROM run_message m
        JOIN run r ON (r.application_id,r.id) = (m.application_id,m.run_id)
        WHERE (m.application_id,m.run_id) = ($1,$2) AND m.applied_at IS NULL AND m.prepared_step IS NULL
          AND r.fence = $3 AND r.status = 'running' AND r.lease_expires_at > clock_timestamp()
          AND r.cancel_requested_at IS NULL ORDER BY m.sequence",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_all(pool)
    .await?)
}

// The run takes its batch under the fence when it commits to continuing
// for new mail or records a request. Funding clears the retry copy later.
async fn deliver_mail(
    tx: &mut sqlx::PgConnection,
    run: RunFence,
    step: Option<u32>,
) -> Result<(), StoreError> {
    query(
        "WITH delivered AS (
        UPDATE team_message i SET delivered=true FROM run_message m
        WHERE (m.application_id,m.run_id)=($1,$2) AND m.sender_kind='agent' AND m.applied_at IS NULL
          AND (i.application_id,i.id)=(m.application_id,m.id) AND NOT i.delivered
    ) UPDATE run_message m SET prepared_step=$3, prepared_sequence=r.step_sequence
      FROM run r WHERE (r.application_id,r.id)=($1,$2) AND $3::bigint IS NOT NULL
        AND (m.application_id,m.run_id)=(r.application_id,r.id)
        AND m.sender_kind='agent' AND m.applied_at IS NULL AND m.prepared_step IS NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(step.map(i64::from))
    .execute(tx)
    .await?;
    Ok(())
}

pub enum RequestCommit {
    InboxChanged,
    Appended(AppendStep),
}

pub async fn commit_request(
    pool: &PgPool,
    run: RunFence,
    kind: StepKind,
    payload: &Value,
    step: u32,
    batch: &[PendingMessage],
) -> Result<RequestCommit, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let state: Option<(bool, bool)> = query_as(
        "SELECT cancel_requested_at IS NOT NULL, ledger_unresumable FROM run
         WHERE (application_id,id,fence) = ($1,$2,$3) AND status = 'running' AND lease_expires_at > clock_timestamp()",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    match state {
        None => return Ok(RequestCommit::Appended(AppendStep::FenceLost)),
        Some((true, _)) => return Ok(RequestCommit::Appended(AppendStep::CancelRequested)),
        Some((_, true)) if !batch.is_empty() => {
            return Ok(RequestCommit::Appended(AppendStep::PayloadTooLarge));
        }
        _ => {}
    }
    let pending = query_as::<_, (Uuid, bool)>(
        "SELECT id,sender_kind='agent' FROM run_message WHERE (application_id,run_id) = ($1,$2)
        AND applied_at IS NULL AND prepared_step IS NULL ORDER BY sequence",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .fetch_all(&mut *tx)
    .await?;
    if !pending
        .iter()
        .map(|(id, _)| *id)
        .eq(batch.iter().map(|row| row.id))
    {
        return Ok(RequestCommit::InboxChanged);
    }
    let outcome = append_locked(&mut tx, run, kind, payload).await?;
    if matches!(outcome, AppendStep::Committed) {
        query(
            "UPDATE box_job SET announced=true WHERE (application_id,run_id)=($1,$2)
            AND final_status IS NOT NULL AND NOT announced",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .execute(&mut *tx)
        .await?;
    }
    if matches!(outcome, AppendStep::Committed) && pending.iter().any(|(_, agent)| *agent) {
        deliver_mail(&mut tx, run, Some(step)).await?;
    }
    let ids: Vec<_> = pending
        .into_iter()
        .filter_map(|(id, agent)| (!agent).then_some(id))
        .collect();
    if !ids.is_empty() && matches!(outcome, AppendStep::Committed) {
        query(
            "WITH advanced AS (
            UPDATE run SET last_event_seq = last_event_seq + cardinality($5::uuid[])
            WHERE (application_id,id,fence) = ($1,$2,$3)
            RETURNING last_event_seq - cardinality($5) AS base, step_sequence
        ), applied AS (
            UPDATE run_message m SET applied_step = $4, applied_ledger_sequence = advanced.step_sequence,
                applied_fence = $3, applied_at = clock_timestamp()
            FROM advanced WHERE (m.application_id,m.run_id) = ($1,$2) AND m.id = ANY($5)
            RETURNING m.id, m.sequence, advanced.base
        ) INSERT INTO run_event (application_id,run_id,seq,type,payload)
          SELECT $1,$2,base + array_position($5,id),'message.applied',
            jsonb_build_object('messageId',id,'sequence',sequence,'step',$4::bigint) FROM applied ORDER BY sequence",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(i64::from(step))
        .bind(ids)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(RequestCommit::Appended(outcome))
}

pub enum CloseOutcome {
    Closed,
    Pending,
    CancelRequested,
    FenceLost,
}

pub async fn close(pool: &PgPool, run: RunFence) -> Result<CloseOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let state: Option<(bool, bool)> = query_as(
        "UPDATE run SET messages_closed_at = CASE
        WHEN cancel_requested_at IS NULL AND NOT EXISTS (
            SELECT FROM run_message WHERE (application_id,run_id) = ($1,$2) AND applied_at IS NULL
        ) THEN coalesce(messages_closed_at,clock_timestamp()) ELSE messages_closed_at END
        WHERE (application_id,id,fence) = ($1,$2,$3) AND status = 'running' AND lease_expires_at > clock_timestamp()
        RETURNING cancel_requested_at IS NOT NULL, messages_closed_at IS NOT NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    if state == Some((false, false)) {
        deliver_mail(&mut tx, run, None).await?;
    }
    tx.commit().await?;
    Ok(match state {
        None => CloseOutcome::FenceLost,
        Some((true, _)) => CloseOutcome::CancelRequested,
        Some((_, true)) => CloseOutcome::Closed,
        Some((_, false)) => CloseOutcome::Pending,
    })
}
