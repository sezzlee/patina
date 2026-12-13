use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId, WorkflowId,
    v1::{ApprovalChoice, ApprovalOutcome, GatewayToolApproval},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::{GrantRow, LiveGateway, catalog, lock_live_grant, open_gateway};
use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
    sessions::ActorScope,
};

#[derive(Clone, Copy)]
pub struct WriteRequest<'a> {
    pub tool_call_id: Uuid,
    pub tool_name: &'a str,
    pub arguments_sha256: [u8; 32],
}

#[derive(Clone, Copy)]
pub struct PendingWrite {
    pub approval_id: Uuid,
    pub operation_id: Uuid,
}

pub enum ApprovalState {
    Waiting,
    Resolved(ApprovalOutcome),
    Closed,
}

pub enum Decision {
    NotFound,
    Closed,
    /// `approve_always` was given for an approval that is not an external MCP tool's.
    NotStanding,
    Recorded(ApprovalOutcome, DateTime<Utc>),
}

/// Whether the application and the run's session forward tool approvals to the end user.
pub(super) async fn forwards_tool_approvals(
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

fn approval_digest(
    row: &GrantRow,
    run: RunFence,
    request: WriteRequest<'_>,
    operation: Uuid,
    schema: &Value,
) -> Result<[u8; 32], StoreError> {
    let bound = json!({
        "applicationId": run.application_id.0, "tenantId": row.tenant_id, "actorId": row.actor_id,
        "runId": run.run_id.0, "attemptId": row.attempt_id, "routerFence": run.fence,
        "productFence": row.product_fence, "grantGeneration": row.grant_generation,
        "registrationGeneration": row.registration, "operationId": operation,
        "server": row.url, "tool": request.tool_name, "schema": schema,
        "argumentsSha256": request.arguments_sha256,
    });
    Ok(Sha256::digest(serde_json::to_vec(&bound)?).into())
}

pub async fn request_approval(
    pool: &PgPool,
    run: RunFence,
    request: WriteRequest<'_>,
    target_summary: &str,
) -> Result<Option<PendingWrite>, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(row) = lock_live_grant(&mut tx, run).await? else {
        return Ok(None);
    };
    if !authorized(&mut tx, run, &row, request.tool_name).await? {
        return Ok(None);
    }
    let operation_id = Uuid::now_v7();
    let schema = write_schema(&mut tx, run, request.tool_name).await?;
    let digest = approval_digest(&row, run, request, operation_id, &schema)?;
    let Some((approval_id, expires_at)) =
        open_approval(&mut tx, run, "gateway_tool", &digest).await?
    else {
        return Ok(None);
    };
    query(
        "INSERT INTO gateway_operation (application_id, run_id, fence, invocation_key, id, effect,
            state, approval_id, tool_call_id, registration_generation, grant_generation, tool_name,
            arguments_sha256)
         VALUES ($1, $2, $3, $4, $5, 'write', 'pending', $6, $4, $7, $8, $9, $10)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(request.tool_call_id)
    .bind(operation_id)
    .bind(approval_id)
    .bind(row.registration)
    .bind(row.grant_generation)
    .bind(request.tool_name)
    .bind(request.arguments_sha256.as_slice())
    .execute(&mut *tx)
    .await?;
    approval_requested(
        &mut tx,
        run,
        approval_id,
        request.tool_call_id,
        expires_at,
        GatewayToolApproval {
            server_id: row.name,
            name: request.tool_name.to_owned(),
            target_summary: target_summary.to_owned(),
        },
    )
    .await?;
    tx.commit().await?;
    Ok(Some(PendingWrite {
        approval_id,
        operation_id,
    }))
}

/// Opens an approval that lasts five minutes or until the attempt's deadline, if sooner.
pub(super) async fn open_approval(
    tx: &mut PgConnection,
    run: RunFence,
    kind: &str,
    digest: &[u8; 32],
) -> Result<Option<(Uuid, DateTime<Utc>)>, StoreError> {
    Ok(query_as(
        "INSERT INTO run_approval (application_id, run_id, fence, kind, request_digest, expires_at)
         SELECT r.application_id, r.id, r.fence, $5, $4,
                LEAST(clock_timestamp() + interval '5 minutes',
                      COALESCE(r.execution_deadline_at, t.started_at + r.deadline_ms * interval '1 millisecond'))
         FROM run r JOIN attempt t ON (t.run_id, t.fence) = (r.id, r.fence)
         WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3)
           AND r.lease_expires_at > clock_timestamp()
           AND COALESCE(r.execution_deadline_at, t.started_at + r.deadline_ms * interval '1 millisecond') > clock_timestamp()
         RETURNING id, expires_at",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(digest.as_slice())
    .bind(kind)
    .fetch_optional(tx)
    .await?)
}

pub(super) async fn approval_requested(
    tx: &mut PgConnection,
    run: RunFence,
    approval_id: Uuid,
    tool_call_id: Uuid,
    expires_at: DateTime<Utc>,
    tool: GatewayToolApproval,
) -> Result<(), StoreError> {
    event(
        tx,
        run,
        "approval.requested",
        json!({
            "approvalId": approval_id, "toolCallId": tool_call_id, "kind": "gateway_tool",
            "command": null, "cwd": null, "reason": null,
            "expiresAt": expires_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "gatewayTool": tool,
        }),
    )
    .await
}

pub async fn approval_state(
    pool: &PgPool,
    run: RunFence,
    approval: Uuid,
) -> Result<ApprovalState, StoreError> {
    let sql = format!(
        "SELECT a.decision, a.expires_at <= clock_timestamp()
         FROM ({} AND r.fence = $3 AND r.lease_expires_at > clock_timestamp()) live
         JOIN gateway_operation o ON o.run_id = live.run_id
         JOIN run_approval a ON (a.application_id, a.run_id, a.fence, a.id) =
                               (o.application_id, o.run_id, o.fence, o.approval_id)
         WHERE o.application_id = $1 AND o.fence = $3 AND a.id = $4
           AND (o.state = 'pending' OR (o.state = 'failed' AND a.decision IN ('declined', 'expired')))
           AND (o.registration_generation, o.grant_generation) = (live.registration, live.grant_generation)",
        super::LIVE_GRANT,
    );
    let row: Option<(Option<String>, bool)> = query_as(&sql)
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(approval)
        .fetch_optional(pool)
        .await?;
    Ok(match row {
        Some((Some(decision), _)) => ApprovalState::Resolved(parse_outcome(&decision)?),
        Some((None, false)) => ApprovalState::Waiting,
        Some((None, true)) => {
            let mut tx = pool.begin().await?;
            if lock_live_grant(&mut tx, run).await?.is_none() {
                return Ok(ApprovalState::Closed);
            }
            let result = record_decision(&mut tx, run, approval, None).await?;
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

pub async fn decide(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
    approval: Uuid,
    decision: ApprovalChoice,
) -> Result<Decision, StoreError> {
    decide_for(pool, scope, Target::Run(run), approval, decision).await
}

pub async fn decide_workflow(
    pool: &PgPool,
    scope: ActorScope<'_>,
    workflow: WorkflowId,
    approval: Uuid,
    decision: ApprovalChoice,
) -> Result<Decision, StoreError> {
    decide_for(pool, scope, Target::Workflow(workflow), approval, decision).await
}

enum Target {
    Run(RunId),
    Workflow(WorkflowId),
}

async fn lock_current_invocation(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    workflow: Uuid,
    run: RunId,
) -> Result<bool, StoreError> {
    Ok(query(
        "SELECT 1 FROM workflow w JOIN workflow_invocation i
           ON (i.application_id,i.workflow_id)=(w.application_id,w.id)
         WHERE (w.application_id,w.id,w.tenant_id,w.actor_id,i.run_id)=($1,$2,$3,$4,$5)
           AND w.rust_owned AND w.status='running' AND w.cancel_requested_at IS NULL AND i.status='running'
         FOR NO KEY UPDATE OF w, i",
    )
    .bind(scope.application_id.0)
    .bind(workflow)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(run.0)
    .fetch_optional(tx)
    .await?
    .is_some())
}

async fn decide_for(
    pool: &PgPool,
    scope: ActorScope<'_>,
    target: Target,
    approval: Uuid,
    decision: ApprovalChoice,
) -> Result<Decision, StoreError> {
    let mut tx = pool.begin().await?;
    let app = scope.application_id;
    super::lock_registration(&mut tx, app).await?;
    let (run, workflow) = match target {
        Target::Run(run) => (run, None),
        Target::Workflow(id) => {
            let Some(child) = query_scalar(
                "SELECT r.id FROM workflow w
                JOIN run r ON (r.application_id,r.workflow_id)=(w.application_id,w.id)
                JOIN run_approval a ON (a.application_id,a.run_id)=(r.application_id,r.id)
                WHERE (w.application_id,w.id,w.tenant_id,w.actor_id,a.id)=($1,$2,$3,$4,$5)
                  AND w.rust_owned",
            )
            .bind(app.0)
            .bind(id.0)
            .bind(scope.tenant_id)
            .bind(scope.actor_id)
            .bind(approval)
            .fetch_optional(&mut *tx)
            .await?
            else {
                return Ok(Decision::NotFound);
            };
            (RunId(child), Some(id.0))
        }
    };
    super::external_writes::lock_approval_server(&mut tx, app, run, approval).await?;
    let scoped: Option<(i32, String)> = query_as(
        "SELECT r.fence, a.kind FROM run r
         JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         JOIN run_approval a ON (a.application_id, a.run_id) = (r.application_id, r.id)
         WHERE (r.application_id, r.id, a.id, s.tenant_id, s.actor_id) = ($1, $2, $3, $4, $5)
           AND r.workflow_id IS NOT DISTINCT FROM $6
           AND ($6 IS NULL OR a.fence = r.fence)
         FOR NO KEY UPDATE OF r",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(approval)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(workflow)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((fence, kind)) = scoped else {
        return Ok(Decision::NotFound);
    };
    if let Some(answered) = earlier_decision(&mut tx, app, run, approval, &decision, &kind).await? {
        return Ok(answered);
    }
    if let Some(id) = workflow
        && !lock_current_invocation(&mut tx, scope, id, run).await?
    {
        return Ok(Decision::NotFound);
    }
    let run = RunFence {
        application_id: app,
        run_id: run,
        fence,
    };
    let open = match kind.as_str() {
        "gateway_tool" => approval_has_live_grant(&mut tx, run, approval).await?,
        "external_tool" => super::external_writes::approval_open(&mut tx, run, approval).await?,
        _ => true,
    };
    if !open {
        return Ok(Decision::Closed);
    }
    let always = matches!(decision, ApprovalChoice::ApproveAlways);
    if always && kind != "external_tool" {
        return Ok(Decision::NotStanding);
    }
    let result = record_decision(
        &mut tx,
        run,
        approval,
        Some(match decision {
            ApprovalChoice::Approve | ApprovalChoice::ApproveAlways => "approved",
            ApprovalChoice::Decline => "declined",
        }),
    )
    .await?;
    if always && matches!(result, Decision::Recorded(ApprovalOutcome::Approved, _)) {
        super::external_writes::always_allow(&mut tx, run, approval).await?;
    }
    tx.commit().await?;
    Ok(match result {
        Decision::Recorded(ApprovalOutcome::Expired, _) => Decision::Closed,
        other => other,
    })
}

/// A repeated decision gets the original receipt, so a client that lost the
/// first response can retry; a different decision is a conflict.
async fn earlier_decision(
    tx: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
    approval: Uuid,
    decision: &ApprovalChoice,
    kind: &str,
) -> Result<Option<Decision>, StoreError> {
    let Some((stored, at)): Option<(String, DateTime<Utc>)> = query_as(
        "SELECT decision, decided_at FROM run_approval
         WHERE (application_id, run_id, id) = ($1, $2, $3) AND decision IS NOT NULL",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(approval)
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(None);
    };
    let outcome = parse_outcome(&stored)?;
    let same = match (decision, outcome) {
        (ApprovalChoice::Approve, ApprovalOutcome::Approved)
        | (ApprovalChoice::Decline, ApprovalOutcome::Declined) => true,
        (ApprovalChoice::ApproveAlways, ApprovalOutcome::Approved) if kind == "external_tool" => {
            query_scalar(
                "SELECT EXISTS (SELECT FROM gateway_operation o JOIN mcp_tool_permission p
                   ON (p.application_id, p.connection_id, p.tool_name) = (o.application_id, o.connection_id, o.tool_name)
                 WHERE (o.application_id, o.run_id, o.approval_id) = ($1, $2, $3)
                   AND p.permission = 'always_allow' AND p.definition_sha256 = o.definition_sha256)",
            )
            .bind(app.0)
            .bind(run.0)
            .bind(approval)
            .fetch_one(&mut *tx)
            .await?
        }
        _ => false,
    };
    Ok(Some(if same {
        Decision::Recorded(outcome, at)
    } else {
        Decision::Closed
    }))
}

async fn approval_has_live_grant(
    tx: &mut PgConnection,
    run: RunFence,
    approval: Uuid,
) -> Result<bool, StoreError> {
    let Some(row) = lock_live_grant(tx, run).await? else {
        return Ok(false);
    };
    let operation: Option<String> = query_scalar(
        "SELECT tool_name FROM gateway_operation WHERE (application_id, run_id, fence, approval_id) = ($1, $2, $3, $4)
           AND state = 'pending' AND (registration_generation, grant_generation) = ($5, $6)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(approval)
    .bind(row.registration)
    .bind(row.grant_generation)
    .fetch_optional(&mut *tx)
    .await?;
    match operation {
        Some(tool) => authorized(tx, run, &row, &tool).await,
        None => Ok(false),
    }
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

pub(super) async fn record_decision(
    tx: &mut PgConnection,
    run: RunFence,
    approval: Uuid,
    decision: Option<&str>,
) -> Result<Decision, StoreError> {
    let row: Option<(String, DateTime<Utc>)> = query_as(
        "WITH instant AS (SELECT clock_timestamp() AS at)
         UPDATE run_approval a SET decision = CASE WHEN a.expires_at <= i.at THEN 'expired' ELSE $5 END,
                                   decided_at = i.at
         FROM run r, instant i
         WHERE (a.application_id, a.run_id, a.fence, a.id) = ($1, $2, $3, $4)
           AND (r.application_id, r.id, r.fence) = (a.application_id, a.run_id, a.fence)
           AND r.status = 'running' AND r.cancel_requested_at IS NULL AND r.lease_expires_at > i.at
           AND a.decision IS NULL AND (a.expires_at <= i.at OR $5 IS NOT NULL)
         RETURNING a.decision, a.decided_at",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(approval)
    .bind(decision)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((decision, decided_at)) = row else {
        return Ok(Decision::Closed);
    };
    let outcome = parse_outcome(&decision)?;
    if matches!(
        outcome,
        ApprovalOutcome::Declined | ApprovalOutcome::Expired
    ) {
        query(
            "UPDATE gateway_operation SET state = 'failed'
             WHERE (application_id, run_id, fence, approval_id) = ($1, $2, $3, $4)
               AND effect = 'write' AND state = 'pending'",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(approval)
        .execute(&mut *tx)
        .await?;
    }
    event(
        tx,
        run,
        "approval.resolved",
        json!({"approvalId": approval, "decision": outcome}),
    )
    .await?;
    Ok(Decision::Recorded(outcome, decided_at))
}

pub(crate) async fn expire_for_finish(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<(), StoreError> {
    let approval_ids: Vec<Uuid> = query_scalar(
        "SELECT a.id FROM run r
         JOIN run_approval a ON (a.application_id, a.run_id, a.fence) = (r.application_id, r.id, r.fence)
         WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3)
           AND r.status = 'running' AND r.cancel_requested_at IS NULL
           AND r.lease_expires_at > clock_timestamp()
           AND a.kind IN ('gateway_tool', 'external_tool') AND a.decision IS NULL AND a.expires_at <= clock_timestamp()
         ORDER BY a.id FOR NO KEY UPDATE OF r",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_all(&mut *tx)
    .await?;
    for approval_id in approval_ids {
        record_decision(tx, run, approval_id, None).await?;
    }
    Ok(())
}

pub(super) fn parse_outcome(outcome: &str) -> Result<ApprovalOutcome, StoreError> {
    Ok(serde_json::from_value(Value::String(outcome.to_owned()))?)
}

pub(super) async fn event(
    tx: &mut PgConnection,
    run: RunFence,
    event_type: &str,
    payload: Value,
) -> Result<(), StoreError> {
    query(
        "WITH seq AS (
             UPDATE run SET last_event_seq = last_event_seq + 1, updated_at = clock_timestamp()
             WHERE (application_id, id, fence) = ($1, $2, $3) RETURNING last_event_seq, retention, workflow_id
         ), advanced AS (
             UPDATE workflow w SET last_event_seq=w.last_event_seq+1, updated_at=clock_timestamp()
             FROM seq, workflow_invocation i
             WHERE (w.application_id,w.id)=($1,seq.workflow_id) AND w.rust_owned
               AND (i.application_id,i.workflow_id,i.run_id)=(w.application_id,w.id,$2)
               AND i.status='running' AND $4 IN ('approval.requested','approval.resolved')
             RETURNING w.id,w.last_event_seq,i.path,w.updated_at
         ), mirrored AS (
             INSERT INTO workflow_event(application_id,workflow_id,seq,type,payload,created_at)
             SELECT $1,id,last_event_seq,$4,$5::jsonb || jsonb_build_object('path',path),updated_at FROM advanced
         )
         INSERT INTO run_event (application_id, run_id, seq, type, payload)
         SELECT $1, $2, last_event_seq, $4,
                CASE WHEN retention = 'none' THEN redact_unretained_event($4, $5) ELSE $5 END
         FROM seq",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(event_type)
    .bind(payload)
    .execute(tx)
    .await?;
    Ok(())
}

pub async fn authorize_write(
    pool: &PgPool,
    run: RunFence,
    request: WriteRequest<'_>,
    pending: PendingWrite,
    initial: &LiveGateway,
) -> Result<Option<LiveGateway>, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(row) = lock_live_grant(&mut tx, run).await? else {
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
        "UPDATE gateway_operation o SET state = 'sent' FROM run_approval a, run r, attempt t
         WHERE (o.application_id, o.run_id, o.fence, o.id) = ($1, $2, $3, $4)
           AND (a.application_id, a.run_id, a.fence, a.id) = (o.application_id, o.run_id, o.fence, o.approval_id)
           AND (r.application_id, r.id, r.fence) = (o.application_id, o.run_id, o.fence)
           AND (t.run_id, t.fence) = (r.id, r.fence)
           AND (o.approval_id, o.tool_call_id, o.tool_name, o.arguments_sha256) = ($5, $6, $7, $8)
           AND a.request_digest = $9 AND a.decision = 'approved' AND a.decided_at <= a.expires_at
           AND r.lease_expires_at > clock_timestamp() AND r.gateway_write_in_flight IS NULL
           AND COALESCE(r.execution_deadline_at, t.started_at + r.deadline_ms * interval '1 millisecond') > clock_timestamp()
           AND o.state = 'pending'",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(pending.operation_id)
    .bind(pending.approval_id)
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
        "UPDATE run SET gateway_write_in_flight = $4
         WHERE (application_id, id, fence) = ($1, $2, $3)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(pending.operation_id)
    .execute(&mut *tx)
    .await?;
    let gateway = open_gateway(run, row)?;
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
