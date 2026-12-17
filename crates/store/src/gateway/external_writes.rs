//! Writes to an external MCP server. Each one is approved by the end user, bound to what
//! they approved, and sent at most once under the run's fence; an unknown outcome leaves
//! `gateway_write_in_flight` set so recovery puts the run in `needs_attention`.

use patina_contracts::{ApplicationId, v1::InputRequest};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgConnection, PgPool, query, query_as};
use uuid::Uuid;

use super::writes::{self, PendingWrite};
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
    parked: bool,
) -> Result<Option<Target>, StoreError> {
    if !writes::forwards_tool_approvals(tx, run).await? {
        return Ok(None);
    }
    Ok(query_as(
        "SELECT s.name, s.url, c.id AS connection_id, c.grant_generation, c.tenant_id,
                c.actor_id, CASE WHEN r.execution_policy_version<>'root-ledger-v2' THEN p.definition_sha256 END AS always_allowed
         FROM run r
         JOIN attempt t ON (t.run_id, t.fence) = (r.id, r.fence)
         JOIN run_mcp_server m ON (m.application_id, m.run_id) = (r.application_id, r.id)
         JOIN mcp_server s ON (s.application_id, s.id) = (m.application_id, m.server_id)
         JOIN mcp_oauth_connection c
           ON (c.application_id, c.server_id, c.id) = (m.application_id, m.server_id, m.connection_id)
         LEFT JOIN mcp_tool_permission p
           ON (p.application_id, p.connection_id, p.tool_name) = (c.application_id, c.id, $5)
         WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3) AND m.server_id = $4
           AND r.cancel_requested_at IS NULL
           AND (($6 AND r.status = 'waiting_mcp_task' AND r.paused_budget IS NOT NULL)
                OR (NOT $6 AND r.status = 'running'
           AND r.lease_expires_at > clock_timestamp()
           AND (COALESCE(r.execution_deadline_at, t.started_at + r.deadline_ms * interval '1 millisecond') > clock_timestamp() OR (r.deadline_ms IS NULL AND r.execution_deadline_at IS NULL AND r.paused_budget IS NULL))))
           AND execution_external_allowed(r,s,m,true) AND s.enabled AND s.allow_writes AND m.auth_mode = ANY(s.auth_modes) AND c.status = 'active'
           AND (s.tool_ceiling ->> 'mode' = 'all' OR s.tool_ceiling -> 'tools' ? $5)
           AND (m.tool_policy ->> 'mode' = 'all' OR m.tool_policy -> 'tools' ? $5)
           AND p.permission IS DISTINCT FROM 'never'
         FOR SHARE OF s, c",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(server)
    .bind(tool).bind(parked)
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
        "actorId": target.actor_id, "runId": run.run_id.0, "toolCallId": write.tool_call_id,
        "operationId": operation, "serverId": write.server_id,
        "server": target.url, "connectionId": target.connection_id,
        "grantGeneration": target.grant_generation, "tool": write.tool_name,
        "definitionSha256": write.definition_sha256, "argumentsSha256": write.arguments_sha256,
    });
    Ok(Sha256::digest(serde_json::to_vec(&bound)?).into())
}

pub enum Permission {
    Refused,
    Ask,
    Allowed(PendingWrite),
}

pub async fn permission(
    pool: &PgPool,
    run: RunFence,
    write: ExternalWrite<'_>,
) -> Result<Permission, StoreError> {
    let mut tx = pool.begin().await?;
    if let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await?
        && !guard.permits(&mut tx, run).await?
    {
        return Ok(Permission::Refused);
    }
    lock_server(&mut tx, run.application_id, write.server_id).await?;
    lock_run_fence(&mut tx, run).await?;
    let Some(target) = target(&mut tx, run, write.server_id, write.tool_name, false).await? else {
        return Ok(Permission::Refused);
    };
    if target.always_allowed.as_deref() != Some(write.definition_sha256.as_slice()) {
        return Ok(Permission::Ask);
    }
    let pending = prepare_bound(&mut tx, run, write, &target, None).await?;
    tx.commit().await?;
    Ok(Permission::Allowed(pending))
}

pub(crate) async fn prepare(
    tx: &mut PgConnection,
    run: RunFence,
    write: ExternalWrite<'_>,
    summary: &str,
) -> Result<Option<PendingWrite>, StoreError> {
    let Some(target) = target(tx, run, write.server_id, write.tool_name, false).await? else {
        return Ok(None);
    };
    prepare_bound(tx, run, write, &target, Some(summary))
        .await
        .map(Some)
}

async fn prepare_bound(
    tx: &mut PgConnection,
    run: RunFence,
    write: ExternalWrite<'_>,
    target: &Target,
    summary: Option<&str>,
) -> Result<PendingWrite, StoreError> {
    let operation_id = Uuid::now_v7();
    let digest = approval_digest(run, target, write, operation_id)?;
    let input_id = if let Some(summary) = summary {
        Some(
            crate::run_inputs::insert(
                tx,
                run,
                write.tool_call_id,
                1,
                "write",
                &InputRequest::ExternalMcpWrite {
                    server: target.name.clone(),
                    tool: write.tool_name.into(),
                    target: summary.into(),
                },
                crate::run_inputs::Binding {
                    server: Some(write.server_id),
                    consent: Some(digest),
                },
            )
            .await?,
        )
    } else {
        None
    };
    query(
        "INSERT INTO gateway_operation (application_id, run_id, fence, invocation_key, id, effect,
            state, input_id, tool_call_id, server_id, connection_id, tool_name, arguments_sha256,
            definition_sha256,consent_digest)
         VALUES ($1, $2, $3, $4, $5, 'write', 'pending', $6, $4, $7, $8, $9, $10, $11,$12)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(write.tool_call_id)
    .bind(operation_id)
    .bind(input_id)
    .bind(write.server_id)
    .bind(target.connection_id)
    .bind(write.tool_name)
    .bind(write.arguments_sha256.as_slice())
    .bind(write.definition_sha256.as_slice())
    .bind(digest.as_slice())
    .execute(&mut *tx)
    .await?;
    Ok(PendingWrite {
        input_id,
        operation_id,
    })
}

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

/// Whether a pending external write can still be decided: its run may still write it, to
/// the same connection grant it was asked for. A connection authorized again since then may
/// belong to another upstream account, so neither an approval nor a standing permission can
/// carry over to it. The target query keeps the connection locked until the decision commits.
pub(crate) async fn input_open(
    tx: &mut PgConnection,
    run: RunFence,
    approval: Uuid,
) -> Result<bool, StoreError> {
    let operation: Option<AskedWrite> = query_as(
        "SELECT o.id, o.server_id, o.tool_name, o.tool_call_id, o.arguments_sha256,
                o.definition_sha256, a.request_digest
         FROM gateway_operation o
         JOIN run_input a ON (a.application_id, a.run_id, a.origin_fence, a.id) =
                               (o.application_id, o.run_id, o.fence, o.input_id)
         WHERE (o.application_id, o.run_id, o.fence, o.input_id) = ($1, $2, $3, $4)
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
    let Some(target) = target(tx, run, asked.server_id, &asked.tool_name, true).await? else {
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
    let ledger = crate::ledger::Guard::for_fence(&mut tx, run).await?;
    lock_server(&mut tx, run.application_id, write.server_id).await?;
    lock_run_fence(&mut tx, run).await?;
    let Some(target) = target(&mut tx, run, write.server_id, write.tool_name, false).await? else {
        return Ok(false);
    };
    let digest = approval_digest(run, &target, write, pending.operation_id)?;
    let updated = query(
        "UPDATE gateway_operation o SET state = 'sent', fence = $3
         FROM run r, attempt t
         WHERE (o.application_id, o.run_id, o.id) = ($1, $2, $4)
           AND (r.application_id, r.id, r.fence) = ($1, $2, $3)
           AND (t.run_id, t.fence) = (r.id, r.fence)
           AND r.status = 'running' AND r.cancel_requested_at IS NULL
           AND o.input_id IS NOT DISTINCT FROM $5
           AND (o.tool_call_id, o.tool_name, o.arguments_sha256) = ($6, $7, $8)
           AND o.consent_digest = $11 AND (o.server_id, o.connection_id) = ($9, $10)
           AND ((o.input_id IS NULL AND $12) OR EXISTS (
               SELECT FROM run_input i
               WHERE (i.application_id, i.run_id, i.id) = (o.application_id, o.run_id, o.input_id)
                 AND i.tool_call_id = o.tool_call_id AND i.request_digest = o.consent_digest
                 AND i.source = 'external_mcp_write' AND i.state = 'answered'
                 AND i.resolution IN ('approve', 'approve_always')
           ))
           AND r.lease_expires_at > clock_timestamp() AND (r.execution_deadline_at > clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL))
           AND r.gateway_write_in_flight IS NULL AND o.state = 'pending'",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(pending.operation_id)
    .bind(pending.input_id)
    .bind(write.tool_call_id)
    .bind(write.tool_name)
    .bind(write.arguments_sha256.as_slice())
    .bind(write.server_id)
    .bind(target.connection_id)
    .bind(digest.as_slice())
    .bind(target.always_allowed.as_deref() == Some(write.definition_sha256.as_slice()))
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Ok(false);
    }
    query(
        // Settlement clears the transport marker. Only a durable result or park
        // makes a replay of this tool safe after an approved send.
        "UPDATE run SET gateway_write_in_flight = $4, step_mutation_pending = true
         WHERE (application_id, id, fence) = ($1, $2, $3)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(pending.operation_id)
    .execute(&mut *tx)
    .await?;
    if let Some(guard) = ledger
        && !guard.permits(&mut tx, run).await?
    {
        return Ok(false);
    }
    tx.commit().await?;
    Ok(true)
}

/// Records that the end user always allows the tool of an approved external write, for the
/// definition the write was asked for.
pub(crate) async fn always_allow(
    tx: &mut PgConnection,
    run: RunFence,
    approval: Uuid,
) -> Result<(), StoreError> {
    query(
        "INSERT INTO mcp_tool_permission (application_id, connection_id, tool_name, permission,
                                          definition_sha256)
         SELECT application_id, connection_id, tool_name, 'always_allow', definition_sha256
         FROM gateway_operation
         WHERE (application_id, run_id, fence, input_id) = ($1, $2, $3, $4)
           AND server_id IS NOT NULL AND definition_sha256 IS NOT NULL
           AND NOT EXISTS(SELECT FROM run WHERE (application_id,id)=($1,$2) AND execution_policy_version='root-ledger-v2')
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
