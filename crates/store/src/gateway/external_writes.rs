//! Writes to an external MCP server. Each one is approved by the end user, bound to what
//! they approved, and sent at most once under the run's fence; an unknown outcome leaves
//! `gateway_write_in_flight` set so recovery puts the run in `needs_attention`.

use patina_contracts::{ApplicationId, RunId, v1::GatewayToolApproval};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgConnection, PgPool, query, query_as};
use uuid::Uuid;

use super::writes::{self, ApprovalState, Decision, PendingWrite};
use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
};

#[derive(Clone, Copy)]
pub struct ExternalWrite<'a> {
    pub server_id: Uuid,
    pub tool_call_id: Uuid,
    pub tool_name: &'a str,
    /// SHA-256 of the tool definition the model was offered.
    pub definition_sha256: [u8; 32],
    pub arguments_sha256: [u8; 32],
}

/// What a write is bound to, read while the run, server and connection are locked.
#[derive(FromRow)]
struct Target {
    name: String,
    url: String,
    connection_id: Uuid,
    grant_generation: i32,
    tenant_id: String,
    actor_id: String,
    attempt_id: Uuid,
    /// The definition the end user always allows this tool for, if they do.
    always_allowed: Option<Vec<u8>>,
}

/// The run's live target for a write to `tool` on `server`: the operator allows writes and
/// the tool, the run selected the tool and an active connection, and approvals are forwarded.
async fn target(
    tx: &mut PgConnection,
    run: RunFence,
    server: Uuid,
    tool: &str,
) -> Result<Option<Target>, StoreError> {
    if !writes::forwards_tool_approvals(tx, run).await? {
        return Ok(None);
    }
    Ok(query_as(
        "SELECT s.name, s.url, c.id AS connection_id, c.grant_generation, c.tenant_id,
                c.actor_id, t.id AS attempt_id, p.definition_sha256 AS always_allowed
         FROM run r
         JOIN attempt t ON (t.run_id, t.fence) = (r.id, r.fence)
         JOIN run_mcp_server m ON (m.application_id, m.run_id) = (r.application_id, r.id)
         JOIN mcp_server s ON (s.application_id, s.id) = (m.application_id, m.server_id)
         JOIN mcp_oauth_connection c
           ON (c.application_id, c.server_id, c.id) = (m.application_id, m.server_id, m.connection_id)
         LEFT JOIN mcp_tool_permission p
           ON (p.application_id, p.connection_id, p.tool_name) = (c.application_id, c.id, $5)
         WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3) AND m.server_id = $4
           AND r.status = 'running' AND r.cancel_requested_at IS NULL
           AND r.lease_expires_at > clock_timestamp()
           AND COALESCE(r.execution_deadline_at, t.started_at + r.deadline_ms * interval '1 millisecond') > clock_timestamp()
           AND s.enabled AND s.allow_writes AND c.status = 'active'
           AND (s.tool_ceiling ->> 'mode' = 'all' OR s.tool_ceiling -> 'tools' ? $5)
           AND (m.tool_policy ->> 'mode' = 'all' OR m.tool_policy -> 'tools' ? $5)
           AND p.permission IS DISTINCT FROM 'never'
         FOR SHARE OF s, c",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(server)
    .bind(tool)
    .fetch_optional(tx)
    .await?)
}

fn approval_digest(
    run: RunFence,
    target: &Target,
    write: ExternalWrite<'_>,
    operation: Uuid,
) -> Result<[u8; 32], StoreError> {
    let bound = json!({
        "applicationId": run.application_id.0, "tenantId": target.tenant_id,
        "actorId": target.actor_id, "runId": run.run_id.0, "attemptId": target.attempt_id,
        "routerFence": run.fence, "operationId": operation, "serverId": write.server_id,
        "server": target.url, "connectionId": target.connection_id,
        "grantGeneration": target.grant_generation, "tool": write.tool_name,
        "definitionSha256": write.definition_sha256, "argumentsSha256": write.arguments_sha256,
    });
    Ok(Sha256::digest(serde_json::to_vec(&bound)?).into())
}

pub enum WriteRequest {
    /// The run may not write with this tool, or the end user never allows it.
    Refused,
    /// The end user is asked to approve the write.
    Asked(PendingWrite),
    /// The end user always allows this tool as it is defined now; the write is approved.
    Allowed(PendingWrite),
}

/// Asks the end user to approve one write, or approves it at once when they always allow
/// the tool with its current definition.
///
/// # Errors
/// Returns an error when the database fails.
pub async fn request_approval(
    pool: &PgPool,
    run: RunFence,
    write: ExternalWrite<'_>,
    target_summary: &str,
) -> Result<WriteRequest, StoreError> {
    let mut tx = pool.begin().await?;
    lock_server(&mut tx, run.application_id, write.server_id).await?;
    lock_run_fence(&mut tx, run).await?;
    let Some(target) = target(&mut tx, run, write.server_id, write.tool_name).await? else {
        return Ok(WriteRequest::Refused);
    };
    let operation_id = Uuid::now_v7();
    let digest = approval_digest(run, &target, write, operation_id)?;
    let Some((approval_id, expires_at)) =
        writes::open_approval(&mut tx, run, "external_tool", &digest).await?
    else {
        return Ok(WriteRequest::Refused);
    };
    query(
        "INSERT INTO gateway_operation (application_id, run_id, fence, invocation_key, id, effect,
            state, approval_id, tool_call_id, server_id, connection_id, tool_name, arguments_sha256,
            definition_sha256)
         VALUES ($1, $2, $3, $4, $5, 'write', 'pending', $6, $4, $7, $8, $9, $10, $11)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(write.tool_call_id)
    .bind(operation_id)
    .bind(approval_id)
    .bind(write.server_id)
    .bind(target.connection_id)
    .bind(write.tool_name)
    .bind(write.arguments_sha256.as_slice())
    .bind(write.definition_sha256.as_slice())
    .execute(&mut *tx)
    .await?;
    let pending = PendingWrite {
        approval_id,
        operation_id,
    };
    if target.always_allowed.as_deref() == Some(write.definition_sha256.as_slice()) {
        // A standing permission is the end user's decision made earlier, so nothing is asked.
        query(
            "UPDATE run_approval SET decision = 'approved', decided_at = clock_timestamp()
             WHERE (application_id, run_id, fence, id) = ($1, $2, $3, $4)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(approval_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(WriteRequest::Allowed(pending));
    }
    writes::approval_requested(
        &mut tx,
        run,
        approval_id,
        write.tool_call_id,
        expires_at,
        GatewayToolApproval {
            server_id: target.name,
            name: write.tool_name.to_owned(),
            target_summary: target_summary.to_owned(),
        },
    )
    .await?;
    tx.commit().await?;
    Ok(WriteRequest::Asked(pending))
}

/// Where the end user's decision on an external write stands.
///
/// # Errors
/// Returns an error when the database fails.
pub async fn approval_state(
    pool: &PgPool,
    run: RunFence,
    approval: Uuid,
) -> Result<ApprovalState, StoreError> {
    let row: Option<(Option<String>, bool)> = query_as(
        "SELECT a.decision, a.expires_at <= clock_timestamp()
         FROM gateway_operation o
         JOIN run r ON (r.application_id, r.id, r.fence) = (o.application_id, o.run_id, o.fence)
         JOIN run_approval a ON (a.application_id, a.run_id, a.fence, a.id) =
                               (o.application_id, o.run_id, o.fence, o.approval_id)
         WHERE (o.application_id, o.run_id, o.fence, a.id) = ($1, $2, $3, $4)
           AND o.server_id IS NOT NULL AND r.status = 'running'
           AND r.cancel_requested_at IS NULL AND r.lease_expires_at > clock_timestamp()
           AND (o.state = 'pending' OR (o.state = 'failed' AND a.decision IN ('declined', 'expired')))",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(approval)
    .fetch_optional(pool)
    .await?;
    Ok(match row {
        Some((Some(decision), _)) => ApprovalState::Resolved(writes::parse_outcome(&decision)?),
        Some((None, false)) => ApprovalState::Waiting,
        Some((None, true)) => {
            let mut tx = pool.begin().await?;
            lock_run_fence(&mut tx, run).await?;
            let result = writes::record_decision(&mut tx, run, approval, None).await?;
            tx.commit().await?;
            match result {
                Decision::Recorded(outcome, _) => ApprovalState::Resolved(outcome),
                Decision::Closed => ApprovalState::Waiting,
                Decision::NotFound | Decision::NotStanding => ApprovalState::Closed,
            }
        }
        None => ApprovalState::Closed,
    })
}

// Parking and server deletion lock the server before the run, so every path that holds both
// takes them in that order.
async fn lock_server(
    tx: &mut PgConnection,
    app: ApplicationId,
    server: Uuid,
) -> Result<(), StoreError> {
    query("SELECT id FROM mcp_server WHERE (application_id, id) = ($1, $2) FOR SHARE")
        .bind(app.0)
        .bind(server)
        .execute(tx)
        .await?;
    Ok(())
}

/// Locks the server of an external write's approval, if it has one, before its run is locked.
pub(super) async fn lock_approval_server(
    tx: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
    approval: Uuid,
) -> Result<(), StoreError> {
    query(
        "SELECT s.id FROM gateway_operation o
         JOIN mcp_server s ON (s.application_id, s.id) = (o.application_id, o.server_id)
         WHERE (o.application_id, o.run_id, o.approval_id) = ($1, $2, $3)
         FOR SHARE OF s",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(approval)
    .execute(tx)
    .await?;
    Ok(())
}

/// Whether a pending external write can still be decided: its run may still write it, to
/// the same connection grant it was asked for. A connection authorized again since then may
/// belong to another upstream account, so neither an approval nor a standing permission can
/// carry over to it. The target query keeps the connection locked until the decision commits.
pub(super) async fn approval_open(
    tx: &mut PgConnection,
    run: RunFence,
    approval: Uuid,
) -> Result<bool, StoreError> {
    let operation: Option<AskedWrite> = query_as(
        "SELECT o.id, o.server_id, o.tool_name, o.tool_call_id, o.arguments_sha256,
                o.definition_sha256, a.request_digest
         FROM gateway_operation o
         JOIN run_approval a ON (a.application_id, a.run_id, a.fence, a.id) =
                               (o.application_id, o.run_id, o.fence, o.approval_id)
         WHERE (o.application_id, o.run_id, o.fence, o.approval_id) = ($1, $2, $3, $4)
           AND o.server_id IS NOT NULL AND o.state = 'pending'",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(approval)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(asked) = operation else {
        return Ok(false);
    };
    let Some(target) = target(tx, run, asked.server_id, &asked.tool_name).await? else {
        return Ok(false);
    };
    let (Some(tool_call_id), Some(arguments), Some(definition)) = (
        asked.tool_call_id,
        asked.arguments_sha256,
        asked.definition_sha256,
    ) else {
        return Ok(false);
    };
    let (Ok(arguments_sha256), Ok(definition_sha256)) = (
        <[u8; 32]>::try_from(arguments.as_slice()),
        <[u8; 32]>::try_from(definition.as_slice()),
    ) else {
        return Ok(false);
    };
    let write = ExternalWrite {
        server_id: asked.server_id,
        tool_call_id,
        tool_name: &asked.tool_name,
        definition_sha256,
        arguments_sha256,
    };
    let digest = approval_digest(run, &target, write, asked.id)?;
    Ok(asked.request_digest == digest)
}

#[derive(FromRow)]
struct AskedWrite {
    id: Uuid,
    server_id: Uuid,
    tool_name: String,
    tool_call_id: Option<Uuid>,
    arguments_sha256: Option<Vec<u8>>,
    definition_sha256: Option<Vec<u8>>,
    request_digest: Vec<u8>,
}

/// Marks an approved write as sent, immediately before it is sent. `false` when the
/// approval, its binding or the run's right to write no longer holds.
///
/// # Errors
/// Returns an error when the database fails; the mark may then have committed.
pub async fn authorize(
    pool: &PgPool,
    run: RunFence,
    write: ExternalWrite<'_>,
    pending: PendingWrite,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    lock_server(&mut tx, run.application_id, write.server_id).await?;
    lock_run_fence(&mut tx, run).await?;
    let Some(target) = target(&mut tx, run, write.server_id, write.tool_name).await? else {
        return Ok(false);
    };
    let digest = approval_digest(run, &target, write, pending.operation_id)?;
    let updated = query(
        "UPDATE gateway_operation o SET state = 'sent' FROM run_approval a, run r
         WHERE (o.application_id, o.run_id, o.fence, o.id) = ($1, $2, $3, $4)
           AND (a.application_id, a.run_id, a.fence, a.id) =
               (o.application_id, o.run_id, o.fence, o.approval_id)
           AND (r.application_id, r.id, r.fence) = (o.application_id, o.run_id, o.fence)
           AND (o.approval_id, o.tool_call_id, o.tool_name, o.arguments_sha256, o.server_id,
                o.connection_id) = ($5, $6, $7, $8, $9, $10)
           AND a.request_digest = $11 AND a.decision = 'approved' AND a.decided_at <= a.expires_at
           AND r.gateway_write_in_flight IS NULL AND o.state = 'pending'",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(pending.operation_id)
    .bind(pending.approval_id)
    .bind(write.tool_call_id)
    .bind(write.tool_name)
    .bind(write.arguments_sha256.as_slice())
    .bind(write.server_id)
    .bind(target.connection_id)
    .bind(digest.as_slice())
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Ok(false);
    }
    query(
        "UPDATE run SET gateway_write_in_flight = $4
         WHERE (application_id, id, fence) = ($1, $2, $3)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(pending.operation_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Records that the end user always allows the tool of an approved external write, for the
/// definition the write was asked for.
pub(super) async fn always_allow(
    tx: &mut PgConnection,
    run: RunFence,
    approval: Uuid,
) -> Result<(), StoreError> {
    query(
        "INSERT INTO mcp_tool_permission (application_id, connection_id, tool_name, permission,
                                          definition_sha256)
         SELECT application_id, connection_id, tool_name, 'always_allow', definition_sha256
         FROM gateway_operation
         WHERE (application_id, run_id, fence, approval_id) = ($1, $2, $3, $4)
           AND server_id IS NOT NULL AND definition_sha256 IS NOT NULL
         ON CONFLICT (application_id, connection_id, tool_name) DO UPDATE
           SET permission = 'always_allow', definition_sha256 = EXCLUDED.definition_sha256,
               updated_at = clock_timestamp()",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(approval)
    .execute(tx)
    .await?;
    Ok(())
}
