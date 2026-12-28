use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, RunId, SessionId, v1::RunModelCallUsage};
use serde_json::Value;
use sqlx::{FromRow, PgPool, query, query_as};
use uuid::Uuid;

use super::AcceptedRun;
use crate::{StoreError, access::scope::ActorScope};

#[derive(Debug, FromRow)]
pub struct RunWithProfile {
    pub anomalies: sqlx::types::Json<Vec<patina_contracts::v1::RunAnomaly>>,
    pub limit_wait: Option<sqlx::types::Json<patina_contracts::v1::LimitWait>>,
    pub waiting_for_box: bool,
    pub waiting_workflow_id: Option<Uuid>,
    pub coordination_wait: Option<sqlx::types::Json<patina_contracts::v1::WaitReason>>,
    pub pending_inputs: sqlx::types::Json<Vec<patina_contracts::v1::PendingInput>>,
    #[sqlx(flatten)]
    pub run: AcceptedRun,
    #[sqlx(try_from = "Uuid")]
    pub application_id: ApplicationId,
    pub idempotency_key: String,
    pub request_digest: Vec<u8>,
    pub input: Value,
    pub instructions: Option<Value>,
    pub output_schema: Option<Value>,
    pub deadline_ms: Option<i32>,
    pub max_output_tokens: i32,
    pub result: Option<Value>,
    pub failure_code: Option<String>,
    pub failure_message: Option<String>,
    pub failure_reason: Option<String>,
    pub attention: Option<String>,
    pub attention_at: Option<DateTime<Utc>>,
    pub input_tokens: Option<i32>,
    pub output_tokens: Option<i32>,
    pub usage_observation: Option<Value>,
    pub model_call_usage: Option<sqlx::types::Json<RunModelCallUsage>>,
    pub fence: i32,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub last_event_seq: i32,
    pub cancel_requested_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub events_purged_at: Option<DateTime<Utc>>,
    pub model: Option<String>,
    pub weight: i16,
}

// Workflow calls and team joins also use the ledger's children wait kind.
// Only the current generation identifies the destination or sealed answer.
macro_rules! coordination_wait {
    () => {
        "CASE WHEN r.status='waiting_mcp_task' AND r.wait_generation IS NOT NULL THEN
           coalesce((SELECT CASE WHEN c.split_group_id IS NOT NULL THEN 'children'
                                 WHEN c.member_tasks IS NOT NULL THEN 'member'
                                 WHEN c.child_workflow_id IS NOT NULL OR c.purged_workflow_id IS NOT NULL THEN 'workflow' END
                       FROM workflow_call c WHERE (c.application_id,c.parent_run_id,c.wait_generation)=
                       (r.application_id,r.id,r.wait_generation) AND c.state='waiting'),
                    (SELECT 'children' FROM run_agent_checkpoint c WHERE (c.application_id,c.run_id,c.fence,c.split_answer_generation)=
                       (r.application_id,r.id,r.fence,r.wait_generation))) END"
    };
}
pub(crate) use coordination_wait;

// The receipt can outlive the child or its current wait. Only link to a
// workflow the caller's session could still read and interact with.
macro_rules! waiting_workflow_id {
    ($tenant:literal, $actor:literal) => {
        concat!("CASE WHEN r.status='waiting_mcp_task' AND r.wait_generation IS NOT NULL
                   AND r.cancel_requested_at IS NULL AND r.limit_wait IS NULL AND r.box_wait_tool_call_id IS NULL
                 THEN (SELECT w.id FROM workflow_call c
                       JOIN workflow w ON (w.application_id,w.id)=(c.application_id,c.child_workflow_id)
                       WHERE (c.application_id,c.parent_run_id,c.wait_generation)=(r.application_id,r.id,r.wait_generation)
                         AND c.state='waiting' AND w.rust_owned AND w.status='running' AND w.cancel_requested_at IS NULL
                         AND NOT workflow_cancel_pending(w.application_id,w.id)
                         AND (w.tenant_id,w.actor_id)=(", $tenant, ",", $actor, ")) END")
    };
}
pub(crate) use waiting_workflow_id;

macro_rules! run_with_profile_sql {
    ($predicate:literal) => {
        concat!(
            "SELECT r.unavailable_tools, r.execution_policy_version, r.experiment_variant_id, r.id, r.application_id, r.session_id, r.status, s.profile_id, s.profile_revision,
                    ", crate::run::runs::reads::waiting_workflow_id!("s.tenant_id", "s.actor_id"), " AS waiting_workflow_id,
                    to_jsonb(", crate::run::runs::reads::coordination_wait!(), ") AS coordination_wait,CASE WHEN r.status='waiting_mcp_task' THEN r.limit_wait END AS limit_wait, r.box_wait_tool_call_id IS NOT NULL AS waiting_for_box, visible_pending_inputs(r.application_id,r.id) AS pending_inputs,r.idempotency_key, r.request_digest, r.input, r.instructions,
                    r.output_schema, r.deadline_ms, r.max_output_tokens,
                    r.result, r.failure_code, r.failure_message,
                    r.failure_reason, r.attention, r.attention_at, r.input_tokens, r.output_tokens,
                    r.usage_observation, r.fence, r.lease_owner, r.lease_expires_at, r.last_event_seq,
                    r.cancel_requested_at,
                    r.created_at, r.updated_at, r.finished_at, r.events_purged_at, r.model, r.weight,
                    (SELECT coalesce(jsonb_agg(jsonb_build_object(
                        'kind', a.kind, 'action', a.action, 'firstSeq', a.first_seq,
                        'count', a.count, 'lastStep', a.last_step) ORDER BY a.first_seq), '[]')
                     FROM run_anomaly a WHERE (a.application_id,a.run_id)=(r.application_id,r.id)) AS anomalies,
                    CASE WHEN r.status IN ('succeeded', 'failed', 'cancelled') THEN (
                        SELECT jsonb_build_object(
                            'cachedInputTokens', sum(c.cache_read_tokens),
                            'reasoningTokens', sum(c.reasoning_tokens),
                            'costUsd', CASE WHEN bool_and(c.cost_usd IS NOT NULL
                                OR (c.credential_kind = 'subscription' AND c.finished_at IS NOT NULL))
                                THEN trim_scale(sum(COALESCE(c.cost_usd, 0)))::text END
                        ) FROM operator_model_call c
                        WHERE (c.application_id, c.run_id) = (r.application_id, r.id)
                    ) END AS model_call_usage
             FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
             WHERE r.application_id = $1::uuid AND ",
            $predicate
        )
    };
}

pub(in crate::run) use run_with_profile_sql;

pub async fn find_run(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run_id: RunId,
) -> Result<Option<RunWithProfile>, StoreError> {
    read_run_with_profile(pool, scope, RunLookup::Id(run_id)).await
}

pub async fn find_run_by_idempotency_key(
    pool: &PgPool,
    scope: ActorScope<'_>,
    session_id: SessionId,
    key: &str,
) -> Result<Option<RunWithProfile>, StoreError> {
    read_run_with_profile(pool, scope, RunLookup::Key(session_id, key)).await
}

enum RunLookup<'a> {
    Id(RunId),
    Key(SessionId, &'a str),
}

async fn read_run_with_profile(
    pool: &PgPool,
    scope: ActorScope<'_>,
    lookup: RunLookup<'_>,
) -> Result<Option<RunWithProfile>, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    let row = match lookup {
        RunLookup::Id(id) => {
            query_as(run_with_profile_sql!(
                "s.tenant_id = $2::text AND s.actor_id = $3::text AND r.id = $4::uuid
             AND r.workflow_id IS NULL AND s.workflow_id IS NULL AND s.split_owner_node_id IS NULL"
            ))
            .bind(scope.application_id.0)
            .bind(scope.tenant_id)
            .bind(scope.actor_id)
            .bind(id.0)
            .fetch_optional(&mut *tx)
            .await?
        }
        RunLookup::Key(session_id, key) => {
            query_as(run_with_profile_sql!(
                "s.tenant_id = $2::text AND s.actor_id = $3::text
             AND r.workflow_id IS NULL AND s.workflow_id IS NULL AND s.split_owner_node_id IS NULL
             AND r.session_id = $4::uuid AND r.idempotency_key = $5::text"
            ))
            .bind(scope.application_id.0)
            .bind(scope.tenant_id)
            .bind(scope.actor_id)
            .bind(session_id.0)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await?
        }
    };
    tx.commit().await?;
    Ok(row)
}
