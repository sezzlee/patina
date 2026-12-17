use patina_contracts::v1::InputRequest;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, query, query_scalar};
use uuid::Uuid;

use super::{GrantRow, LiveGateway, catalog, lock_live_grant, open_gateway};
use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
};

#[derive(Clone, Copy)]
pub struct WriteRequest<'a> {
    pub tool_call_id: Uuid,
    pub tool_name: &'a str,
    pub arguments_sha256: [u8; 32],
}

#[derive(Clone, Copy)]
pub struct PendingWrite {
    pub input_id: Option<Uuid>,
    pub operation_id: Uuid,
}

pub(crate) async fn forwards_tool_approvals(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<bool, StoreError> {
    Ok(query_scalar(
        "SELECT a.allow_approval_forwarding
              AND COALESCE(s.execution_policy ->> 'approvals' = 'forward'
                       AND s.execution_policy ->> 'gatewayApprovalKind' = 'gateway_tool', false)
         FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         JOIN application a ON a.id = r.application_id
         WHERE (r.application_id, r.id) = ($1, $2)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .fetch_one(tx)
    .await?)
}

async fn authorized(
    tx: &mut PgConnection,
    run: RunFence,
    row: &GrantRow,
    tool_name: &str,
) -> Result<bool, StoreError> {
    Ok(forwards_tool_approvals(tx, run).await?
        && catalog::effect_enabled(tx, run, row.registration, tool_name, catalog::Effect::Write)
            .await?)
}

pub async fn permitted(
    pool: &PgPool,
    run: RunFence,
    request: WriteRequest<'_>,
    pending: Option<PendingWrite>,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    if let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await?
        && !guard.permits(&mut tx, run).await?
    {
        return Ok(false);
    }
    let Some(row) = lock_live_grant(&mut tx, run).await? else {
        return Ok(false);
    };
    if !authorized(&mut tx, run, &row, request.tool_name).await? {
        return Ok(false);
    }
    let Some(pending) = pending else {
        return Ok(true);
    };
    let schema = write_schema(&mut tx, run, request.tool_name).await?;
    let digest = approval_digest(&row, run, request, pending.operation_id, &schema)?;
    Ok(query_scalar(
        "SELECT EXISTS (
            SELECT FROM gateway_operation o
            JOIN run_input i ON (i.application_id, i.run_id, i.id, i.tool_call_id) =
                                (o.application_id, o.run_id, o.input_id, o.tool_call_id)
            WHERE (o.application_id, o.run_id, o.id, o.input_id) = ($1, $2, $3, $4)
              AND (o.tool_call_id, o.tool_name, o.arguments_sha256) = ($5, $6, $7)
              AND o.state = 'pending' AND o.server_id IS NULL AND o.effect = 'write'
              AND i.source = 'gateway' AND i.state = 'answered' AND i.resolution = 'approve'
              AND i.request_digest = o.consent_digest AND o.consent_digest = $8
        )",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(pending.operation_id)
    .bind(pending.input_id)
    .bind(request.tool_call_id)
    .bind(request.tool_name)
    .bind(request.arguments_sha256.as_slice())
    .bind(digest.as_slice())
    .fetch_one(&mut *tx)
    .await?)
}

fn approval_digest(
    row: &GrantRow,
    run: RunFence,
    request: WriteRequest<'_>,
    operation: Uuid,
    schema: &Value,
) -> Result<[u8; 32], StoreError> {
    let bound = json!({
        "applicationId": run.application_id.0, "tenantId": row.tenant_id, "actorId": row.actor_id,
        "runId": run.run_id.0, "toolCallId": request.tool_call_id,
        "productFence": row.product_fence, "grantGeneration": row.grant_generation,
        "registrationGeneration": row.registration, "operationId": operation,
        "server": row.url, "tool": request.tool_name, "schema": schema,
        "argumentsSha256": request.arguments_sha256,
    });
    Ok(Sha256::digest(serde_json::to_vec(&bound)?).into())
}

pub(crate) async fn prepare(
    tx: &mut PgConnection,
    run: RunFence,
    request: WriteRequest<'_>,
    target_summary: &str,
) -> Result<Option<PendingWrite>, StoreError> {
    let Some(row) = lock_live_grant(&mut *tx, run).await? else {
        return Ok(None);
    };
    if !authorized(&mut *tx, run, &row, request.tool_name).await? {
        return Ok(None);
    }
    let operation_id = Uuid::now_v7();
    let schema = write_schema(&mut *tx, run, request.tool_name).await?;
    let digest = approval_digest(&row, run, request, operation_id, &schema)?;

    let input_id = crate::run_inputs::insert(
        tx,
        run,
        request.tool_call_id,
        1,
        "write",
        &InputRequest::Gateway {
            server: row.name,
            tool: request.tool_name.into(),
            target: target_summary.into(),
        },
        crate::run_inputs::Binding {
            server: None,
            consent: Some(digest),
        },
    )
    .await?;
    query(
        "INSERT INTO gateway_operation (application_id, run_id, fence, invocation_key, id, effect,
            state, input_id, tool_call_id, registration_generation, grant_generation, tool_name,
            arguments_sha256,consent_digest)
         VALUES ($1, $2, $3, $4, $5, 'write', 'pending', $6, $4, $7, $8, $9, $10,$11)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(request.tool_call_id)
    .bind(operation_id)
    .bind(input_id)
    .bind(row.registration)
    .bind(row.grant_generation)
    .bind(request.tool_name)
    .bind(request.arguments_sha256.as_slice())
    .bind(digest.as_slice())
    .execute(&mut *tx)
    .await?;

    Ok(Some(PendingWrite {
        input_id: Some(input_id),
        operation_id,
    }))
}

pub(crate) async fn input_open(
    tx: &mut PgConnection,
    run: RunFence,
    id: Uuid,
) -> Result<bool, StoreError> {
    let Some(row) = super::waiting_grant(tx, run).await? else {
        return Ok(false);
    };
    let Some((name, call, hash, operation, digest)) =
        sqlx::query_as::<_, (String, Uuid, Vec<u8>, Uuid, Vec<u8>)>(
            "SELECT tool_name, tool_call_id, arguments_sha256, id, consent_digest
         FROM gateway_operation
         WHERE (application_id, run_id, input_id) = ($1, $2, $3)
           AND state = 'pending'",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
    else {
        return Ok(false);
    };
    if !authorized(tx, run, &row, &name).await? {
        return Ok(false);
    }
    let schema = write_schema(tx, run, &name).await?;
    Ok(digest
        == approval_digest(
            &row,
            run,
            WriteRequest {
                tool_call_id: call,
                tool_name: &name,
                arguments_sha256: hash.try_into().map_err(|_| StoreError::InvalidPolicy)?,
            },
            operation,
            &schema,
        )?)
}

async fn write_schema(
    tx: &mut PgConnection,
    run: RunFence,
    name: &str,
) -> Result<Value, StoreError> {
    Ok(query_scalar(
        "SELECT jsonb_build_array(definition -> 'inputSchema', definition -> 'outputSchema')
         FROM mcp_tool_policy WHERE application_id = $1 AND original_name = $2",
    )
    .bind(run.application_id.0)
    .bind(name)
    .fetch_one(tx)
    .await?)
}

pub async fn authorize_write(
    pool: &PgPool,
    run: RunFence,
    request: WriteRequest<'_>,
    pending: PendingWrite,
    initial: &LiveGateway,
) -> Result<Option<LiveGateway>, StoreError> {
    let mut tx = pool.begin().await?;
    super::lock_registration(&mut tx, run.application_id).await?;
    let ledger = crate::ledger::Guard::for_fence(&mut tx, run).await?;
    if !crate::execution::workflow_dispatch_allowed(&mut tx, run).await? {
        return Ok(None);
    }
    let Some(row) = super::locked_registration_grant(&mut tx, run).await? else {
        return Ok(None);
    };
    if row.registration != initial.registration
        || row.authority().grant_generation != initial.authority.grant_generation
        || !authorized(&mut tx, run, &row, request.tool_name).await?
    {
        return Ok(None);
    }
    let schema = write_schema(&mut tx, run, request.tool_name).await?;
    let digest = approval_digest(&row, run, request, pending.operation_id, &schema)?;
    let updated = query(
        "UPDATE gateway_operation o SET state = 'sent', fence = $3
         FROM run r, attempt t
         WHERE (o.application_id, o.run_id, o.id) = ($1, $2, $4)
           AND (r.application_id, r.id, r.fence) = ($1, $2, $3)
           AND (t.run_id, t.fence) = (r.id, r.fence)
           AND r.status = 'running' AND r.cancel_requested_at IS NULL
           AND o.input_id = $5 AND o.server_id IS NULL AND o.effect = 'write'
           AND (o.tool_call_id, o.tool_name, o.arguments_sha256) = ($6, $7, $8)
           AND o.consent_digest = $9
           AND EXISTS (
               SELECT FROM run_input i
               WHERE (i.application_id, i.run_id, i.id) = (o.application_id, o.run_id, o.input_id)
                 AND i.tool_call_id = o.tool_call_id AND i.request_digest = o.consent_digest
                 AND i.source = 'gateway' AND i.state = 'answered' AND i.resolution = 'approve'
           )
           AND r.lease_expires_at > clock_timestamp() AND r.gateway_write_in_flight IS NULL
           AND (COALESCE(r.execution_deadline_at, t.started_at + r.deadline_ms * interval '1 millisecond') > clock_timestamp() OR (r.deadline_ms IS NULL AND r.execution_deadline_at IS NULL AND r.paused_budget IS NULL))
           AND o.state = 'pending'",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(pending.operation_id)
    .bind(pending.input_id)
    .bind(request.tool_call_id)
    .bind(request.tool_name)
    .bind(request.arguments_sha256.as_slice())
    .bind(digest.as_slice())
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Ok(None);
    }
    query(
        // Settlement clears only the transport marker. A model turn needs a
        // durable tool result before replay. A direct workflow write has no
        // such step and can only finish on this attempt.
        "UPDATE run r SET gateway_write_in_flight = $4,
             step_mutation_pending = s.gateway_target IS NULL,
             ledger_unresumable = r.ledger_unresumable OR s.gateway_target IS NOT NULL
         FROM session s WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3)
           AND (s.application_id, s.id) = (r.application_id, r.session_id)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(pending.operation_id)
    .execute(&mut *tx)
    .await?;
    let gateway = open_gateway(run, row)?;
    if let Some(guard) = ledger
        && !guard.permits(&mut tx, run).await?
    {
        return Ok(None);
    }
    tx.commit().await?;
    Ok(Some(gateway))
}

pub async fn settle(
    pool: &PgPool,
    run: RunFence,
    operation: Uuid,
    succeeded: bool,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let locked: Option<Uuid> = query_scalar(
        "SELECT id FROM run WHERE (application_id, id, fence) = ($1, $2, $3)
         AND status = 'running' AND lease_expires_at > clock_timestamp()
         AND gateway_write_in_flight = $4",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(operation)
    .fetch_optional(&mut *tx)
    .await?;
    if locked.is_none() {
        return Ok(false);
    }
    let updated = query(
        "UPDATE gateway_operation SET state = $5
         WHERE (application_id, run_id, fence, id) = ($1, $2, $3, $4)
           AND effect = 'write' AND state = 'sent'",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(operation)
    .bind(if succeeded { "succeeded" } else { "failed" })
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Ok(false);
    }
    query(
        "UPDATE run SET gateway_write_in_flight = NULL
         WHERE (application_id, id, fence) = ($1, $2, $3)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}
