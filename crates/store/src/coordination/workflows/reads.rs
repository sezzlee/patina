use chrono::{DateTime, SecondsFormat, Utc};
use patina_contracts::{
    ProfileId, RunId, WorkflowId,
    v1::{
        ListWorkflowEventsResponse, ListWorkflowInvocationsResponse, PositiveInt, Workflow,
        WorkflowEvent, WorkflowEventBody, WorkflowFailure, WorkflowInvocation,
        WorkflowInvocationCounts, WorkflowInvocationFailure, WorkflowInvocationStatus,
        WorkflowOutcome, WorkflowPageQuery, WorkflowStatus, WorkflowUsage,
    },
};
use serde_json::Value;
use sqlx::{
    FromRow, PgConnection, PgPool, Postgres, Transaction, query_as, query_scalar, types::Json,
};
use uuid::Uuid;

use super::WorkflowStoreError;
use crate::access::scope::ActorScope;

fn timestamp(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Millis, true)
}

#[derive(FromRow)]
struct WorkflowRow {
    execution_root_id: Option<Uuid>,
    execution_node_id: Option<Uuid>,
    effective_resource_limits: Option<Json<patina_contracts::v1::ResourceLimits>>,
    effective_limits: Option<Json<patina_contracts::v1::WorkflowLimits>>,
    waiting_on: Option<Json<patina_contracts::v1::LimitReason>>,
    spend: Option<sqlx::types::Json<patina_contracts::v1::ExecutionSpend>>,
    execution_policy_version: String,
    experiment_variant_id: Option<String>,
    definition_identity: Option<Json<patina_contracts::v1::DefinitionIdentity>>,
    snapshot_digest: Option<String>,
    deadline_at: DateTime<Utc>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    #[sqlx(try_from = "i32")]
    last_event_seq: u64,
    status: String,
    result: Option<Json<Value>>,
    failure: Option<Json<WorkflowFailure>>,
    #[sqlx(try_from = "i64")]
    pending: u64,
    #[sqlx(try_from = "i64")]
    running: u64,
    #[sqlx(try_from = "i64")]
    succeeded: u64,
    #[sqlx(try_from = "i64")]
    failed: u64,
    input_tokens: Option<i64>,
    output_tokens: Option<i64>,
}

pub(super) async fn load(
    connection: &mut PgConnection,
    scope: ActorScope<'_>,
    id: WorkflowId,
) -> Result<Option<Workflow>, WorkflowStoreError> {
    let Some(row) = query_as::<_, WorkflowRow>(
        "SELECT w.execution_policy_version,w.experiment_variant_id,w.definition_identity,(SELECT digest FROM execution_snapshot WHERE application_id=w.application_id AND id=w.snapshot_id) AS snapshot_digest,workflow_deadline(w.deadline_at,w.paused_budget) AS deadline_at, w.created_at, w.updated_at, w.last_event_seq, w.status, w.result, w.failure,
                counts.*, usage.input_tokens, usage.output_tokens,
                e.id AS execution_root_id,n.id AS execution_node_id,execution_spend(e.application_id,e.id,n.id) AS spend,
                CASE WHEN e.state='open' AND w.status='running' THEN
                  coalesce(to_jsonb(execution_spend_limit(e.application_id,e.id)), (SELECT limit_wait->'reason' FROM run r WHERE (r.application_id,r.workflow_id)=(w.application_id,w.id)
                      AND status='waiting_mcp_task' AND limit_wait IS NOT NULL ORDER BY limit_wait_at,id LIMIT 1))
                END AS waiting_on,
                CASE WHEN n.id IS NOT NULL THEN jsonb_build_object('maxInvocations',w.max_invocations,
                  'maxParallel',w.max_parallel,'maxAttempts',w.max_attempts) END AS effective_limits,
                CASE WHEN n.id IS NOT NULL THEN jsonb_strip_nulls(jsonb_build_object(
                  'maxDepth',n.depth_ceiling,'maxParallel',n.parallel_ceiling,'executionMs',e.execution_limit_us/1000,
                  'wallMs',trunc(extract(epoch FROM e.wall_deadline_at-e.admitted_at)*1000)::bigint,
                  'humanWaitMs',e.human_wait_limit_us/1000,'maxUsd',e.max_usd,'maxModelAttempts',attempts.ceiling,
                  'maxModelTurns',turns.ceiling)) END AS effective_resource_limits
         FROM workflow w
         LEFT JOIN execution_root e ON (e.application_id,e.id)=(w.application_id,w.execution_root_id) AND e.ledger_format=2
         LEFT JOIN execution_node n ON (n.application_id,n.root_id,n.id)=(e.application_id,e.id,w.execution_node_id)
         LEFT JOIN execution_allocation attempts ON (attempts.application_id,attempts.root_id,attempts.node_id,attempts.dimension)=(e.application_id,e.id,e.id,'model_attempts')
         LEFT JOIN execution_allocation turns ON (turns.application_id,turns.root_id,turns.node_id,turns.dimension)=(e.application_id,e.id,e.id,'model_turns')
         CROSS JOIN LATERAL (
            SELECT count(*) FILTER (WHERE status = 'pending') AS pending,
                   count(*) FILTER (WHERE status = 'running') AS running,
                   count(*) FILTER (WHERE status = 'succeeded') AS succeeded,
                   count(*) FILTER (WHERE status = 'failed') AS failed
            FROM workflow_invocation WHERE application_id = w.application_id AND workflow_id = w.id
         ) counts
         CROSS JOIN LATERAL (
            SELECT CASE WHEN bool_and(input_tokens IS NOT NULL) THEN sum(input_tokens) END AS input_tokens,
                   CASE WHEN bool_and(output_tokens IS NOT NULL) THEN sum(output_tokens) END AS output_tokens
            FROM run WHERE application_id = w.application_id AND workflow_id = w.id
         ) usage
         WHERE w.application_id = $1 AND w.id = $2 AND w.rust_owned
           AND w.tenant_id = $3 AND w.actor_id = $4",
    )
    .bind(scope.application_id.0)
    .bind(id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(connection)
    .await? else {
        return Ok(None);
    };
    let status = if row.status == "running" {
        WorkflowStatus::Running {}
    } else {
        match terminal(&row.status, row.result, row.failure)? {
            WorkflowOutcome::Succeeded { result } => WorkflowStatus::Succeeded { result },
            WorkflowOutcome::Failed { failure } => WorkflowStatus::Failed { failure },
            WorkflowOutcome::Cancelled {} => WorkflowStatus::Cancelled {},
        }
    };
    Ok(Some(Workflow {
        execution_root_id: row.execution_root_id,
        execution_node_id: row.execution_node_id,
        effective_limits: row.effective_limits.map(|j| j.0),
        effective_resource_limits: row.effective_resource_limits.map(|j| j.0),
        waiting_on: row.waiting_on.map(|j| j.0),
        spend: row.spend.map(|s| s.0),
        execution_policy_version: row.execution_policy_version,
        experiment_variant_id: row.experiment_variant_id,
        definition: row.definition_identity.map(|v| v.0),
        snapshot_digest: row.snapshot_digest,
        id,
        deadline_at: timestamp(row.deadline_at),
        created_at: timestamp(row.created_at),
        updated_at: timestamp(row.updated_at),
        last_event_seq: row.last_event_seq,
        invocations: WorkflowInvocationCounts {
            pending: row.pending,
            running: row.running,
            succeeded: row.succeeded,
            failed: row.failed,
        },
        usage: WorkflowUsage {
            input_tokens: row.input_tokens.map(u64::try_from).transpose()?,
            output_tokens: row.output_tokens.map(u64::try_from).transpose()?,
        },
        status,
    }))
}

pub async fn get_workflow(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: WorkflowId,
) -> Result<Option<Workflow>, WorkflowStoreError> {
    let mut connection = pool.acquire().await?;
    load(&mut connection, scope, id).await
}

async fn page(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: WorkflowId,
    after: u64,
    limit: u64,
) -> Result<Option<Transaction<'static, Postgres>>, WorkflowStoreError> {
    WorkflowPageQuery { after, limit }.validate()?;
    let mut tx = pool.begin().await?;
    let found: Option<Uuid> = query_scalar(
        "SELECT id FROM workflow WHERE application_id = $1 AND id = $2 AND rust_owned
           AND tenant_id = $3 AND actor_id = $4 FOR KEY SHARE",
    )
    .bind(scope.application_id.0)
    .bind(id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(&mut *tx)
    .await?;
    Ok(found.map(|_| tx))
}

#[derive(FromRow)]
struct EventRow {
    seq: Json<PositiveInt>,
    created_at: DateTime<Utc>,
    body: Json<WorkflowEventBody>,
}

pub async fn list_workflow_events(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: WorkflowId,
    after: u64,
    limit: u64,
) -> Result<Option<ListWorkflowEventsResponse>, WorkflowStoreError> {
    let Some(mut tx) = page(pool, scope, id, after, limit).await? else {
        return Ok(None);
    };
    let rows = query_as::<_, EventRow>(
        "SELECT to_jsonb(event.seq) AS seq, created_at, payload || jsonb_build_object('type', type) AS body
         FROM workflow_event event WHERE application_id = $1 AND workflow_id = $2 AND event.seq > $3
         ORDER BY event.seq LIMIT $4",
    )
    .bind(scope.application_id.0)
    .bind(id.0)
    .bind(i32::try_from(after).unwrap_or(i32::MAX))
    .bind(i64::try_from(limit)?)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let events = rows
        .into_iter()
        .map(|row| WorkflowEvent {
            v: 1,
            workflow_id: id,
            seq: row.seq.0,
            at: timestamp(row.created_at),
            body: row.body.0,
        })
        .collect();
    Ok(Some(ListWorkflowEventsResponse { events }))
}

#[derive(FromRow)]
struct InvocationRow {
    path: String,
    ordinal: Json<PositiveInt>,
    node_id: String,
    target_identity: Option<Json<patina_contracts::v1::WorkflowTarget>>,
    profile_id: Option<String>,
    profile_revision: Option<Json<PositiveInt>>,
    status: Json<WorkflowInvocationStatus>,
    #[sqlx(try_from = "i32")]
    attempts: u64,
    label: Option<String>,
    phase: Option<String>,
    run_id: Option<Uuid>,
    waiting_workflow_id: Option<Uuid>,
    wait_reason: Option<Json<patina_contracts::v1::WaitReason>>,
    pending_inputs: Json<Vec<patina_contracts::v1::PendingInput>>,
    unavailable_tools: Json<Vec<patina_contracts::v1::UnavailableTool>>,
    failure: Option<Json<WorkflowInvocationFailure>>,
}

impl From<InvocationRow> for WorkflowInvocation {
    fn from(row: InvocationRow) -> Self {
        Self {
            path: row.path,
            ordinal: row.ordinal.0,
            node_id: row.node_id,
            target: row.target_identity.map(|v| v.0),
            profile_id: row.profile_id.map(ProfileId),
            profile_revision: row.profile_revision.map(|revision| revision.0),
            status: row.status.0,
            attempts: row.attempts,
            label: row.label,
            phase: row.phase,
            run_id: row.run_id.map(RunId),
            waiting_workflow_id: row.waiting_workflow_id.map(WorkflowId),
            wait_reason: row.wait_reason.map(|v| v.0),
            pending_inputs: row.pending_inputs.0,
            unavailable_tools: row.unavailable_tools.0,
            failure: row.failure.map(|failure| failure.0),
        }
    }
}

pub async fn list_workflow_invocations(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: WorkflowId,
    after: u64,
    limit: u64,
) -> Result<Option<ListWorkflowInvocationsResponse>, WorkflowStoreError> {
    let Some(mut tx) = page(pool, scope, id, after, limit).await? else {
        return Ok(None);
    };
    let mut rows = query_as::<_, InvocationRow>(
        concat!("SELECT inv.target_identity,inv.path, to_jsonb(inv.ordinal) AS ordinal, inv.node_id, inv.profile_id,
                to_jsonb(inv.profile_revision) AS profile_revision, to_jsonb(inv.status) AS status,
                inv.attempts, inv.label, inv.phase, inv.run_id,
                wait.wait_reason, wait.waiting_workflow_id,
                coalesce(w.user_catalog_agent_rights->inv.node_id->'unavailableTools','[]'::jsonb) AS unavailable_tools,
                visible_pending_inputs(inv.application_id,inv.run_id) AS pending_inputs, CASE WHEN inv.failure_code IS NOT NULL THEN
                  jsonb_build_object('code', inv.failure_code, 'message', inv.failure_message) END AS failure
         FROM workflow_invocation inv
         JOIN workflow w ON (w.application_id,w.id)=(inv.application_id,inv.workflow_id)
         LEFT JOIN LATERAL (
            SELECT to_jsonb(CASE WHEN r.limit_wait IS NOT NULL THEN 'limit' WHEN r.box_wait_tool_call_id IS NOT NULL THEN 'box'
                    WHEN pending_inputs(r.application_id,r.id) <> '[]'::jsonb THEN 'input'
                    ELSE coalesce(", crate::run::runs::reads::coordination_wait!(), ", 'mcp_task') END::text) AS wait_reason,
                   ", crate::run::runs::reads::waiting_workflow_id!("s.tenant_id", "s.actor_id"), " AS waiting_workflow_id
            FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
            WHERE (r.application_id,r.workflow_id,r.id)=(inv.application_id,inv.workflow_id,inv.run_id)
              AND (s.tenant_id,s.actor_id)=($5,$6) AND inv.status='running' AND r.status='waiting_mcp_task'
         ) wait ON true
         WHERE inv.application_id = $1 AND inv.workflow_id = $2 AND inv.ordinal > $3
         ORDER BY inv.ordinal LIMIT $4"),
    )
    .bind(scope.application_id.0)
    .bind(id.0)
    .bind(i32::try_from(after).unwrap_or(i32::MAX))
    .bind(i64::try_from(limit)? + 1)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let next_after = if rows.len() > usize::try_from(limit)? {
        rows.pop();
        rows.last().map(|row| row.ordinal.0)
    } else {
        None
    };
    Ok(Some(ListWorkflowInvocationsResponse {
        invocations: rows.into_iter().map(Into::into).collect(),
        next_after,
    }))
}

pub(super) fn terminal(
    status: &str,
    result: Option<Json<Value>>,
    failure: Option<Json<WorkflowFailure>>,
) -> Result<WorkflowOutcome, WorkflowStoreError> {
    match (status, result, failure) {
        ("succeeded", Some(Json(result)), None) => Ok(WorkflowOutcome::Succeeded { result }),
        ("failed", None, Some(Json(failure))) => Ok(WorkflowOutcome::Failed { failure }),
        ("cancelled", None, None) => Ok(WorkflowOutcome::Cancelled {}),
        _ => Err(WorkflowStoreError::InvalidState),
    }
}
