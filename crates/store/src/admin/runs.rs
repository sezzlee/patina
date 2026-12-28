use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId, RunStatus, SessionId,
    admin::{
        AdminRunAttempt, AdminRunSort, ListAdminRunsQuery, ProviderFailureDetail,
        UnavailableToolCounts, WorkspaceDropReport,
    },
    v1::UsageObservation,
};
use serde_json::Value;
use sqlx::{FromRow, PgPool, QueryBuilder, query_as, query_scalar, types::Json};
use uuid::Uuid;

use crate::{
    StoreError, database::rows::DbRunStatus, run::runs::cancel::cancel_run_in_transaction,
};

#[derive(FromRow)]
pub struct OperatorRun {
    pub execution_policy_version: String,
    pub experiment_variant_id: Option<String>,
    #[sqlx(try_from = "Uuid")]
    pub id: RunId,
    #[sqlx(try_from = "Uuid")]
    pub application_id: ApplicationId,
    #[sqlx(try_from = "Uuid")]
    pub session_id: SessionId,
    pub tenant_id: String,
    pub actor_id: String,
    pub profile_id: Option<String>,
    pub profile_revision: Option<i32>,
    pub credential_ref: Option<String>,
    #[sqlx(try_from = "DbRunStatus")]
    pub status: RunStatus,
    pub model: Option<String>,
    pub deadline_ms: Option<i32>,
    pub execution_deadline_at: Option<DateTime<Utc>>,
    pub failure_code: Option<String>,
    pub failure_message: Option<String>,
    pub attempts_count: i64,
    pub total_cost_usd: Option<String>,
    pub total_input_tokens: Option<i64>,
    pub total_output_tokens: Option<i64>,
    pub duration_ms: Option<i64>,
    pub attention: Option<String>,
    pub limit_wait: Option<sqlx::types::Json<patina_contracts::v1::LimitWait>>,
    pub waiting_for_box: bool,
    pub waiting_workflow_id: Option<Uuid>,
    pub coordination_wait: Option<sqlx::types::Json<patina_contracts::v1::WaitReason>>,
    pub pending_inputs: sqlx::types::Json<Vec<patina_contracts::v1::PendingInput>>,
    pub input_tokens: Option<i32>,
    pub output_tokens: Option<i32>,
    pub usage_observation: Option<Json<UsageObservation>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub cancel_requested_at: Option<DateTime<Utc>>,
}

#[derive(FromRow)]
pub struct OperatorRunDetail {
    pub unavailable_tools: Option<Json<UnavailableToolCounts>>,
    #[sqlx(flatten)]
    pub run: OperatorRun,
    pub workflow_step: Option<Json<patina_contracts::admin::AdminWorkflowStep>>,
    pub provider_detail: Option<Json<ProviderFailureDetail>>,
    pub application_name: String,
    pub agent_identity: Option<Json<patina_contracts::v1::DefinitionIdentity>>,
    pub snapshot_id: Option<Uuid>,
    pub team: Option<Json<patina_contracts::admin::AdminTeamRun>>,
    pub attention_at: Option<DateTime<Utc>>,
    pub attempts: Json<Vec<AdminRunAttempt>>,
    pub last_event_seq: i32,
    pub last_event_type: Option<String>,
    pub last_event_at: Option<DateTime<Utc>>,
    pub events_purged: bool,
    pub cache_read_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub input: Value,
    pub instructions: Option<Value>,
    pub result: Option<Value>,
    pub workspace_drops: Option<Json<WorkspaceDropReport>>,
}

macro_rules! effective_model {
    () => {
        "NULLIF(COALESCE(r.model, CASE WHEN jsonb_typeof(p.settings->'model') = 'string'
                                      THEN p.settings->>'model' END), '')"
    };
}

pub(crate) use effective_model;

macro_rules! select_runs {
    ($predicate:literal) => {
        concat!(
            "WITH selected AS (
               SELECT r.*, s.tenant_id, s.actor_id, s.profile_id, s.profile_revision,s.agent_identity,
                      p.credential_ref, ",
            effective_model!(),
            " AS effective_model
               FROM run r
               JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
               LEFT JOIN profile_revision p
                 ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
               WHERE ",
            $predicate
        )
    };
}

macro_rules! total_model_call_cost {
    () => {
        "CASE WHEN count(*) = count(c.cost_usd) THEN COALESCE(sum(c.cost_usd), 0) END"
    };
}

macro_rules! operator_run_sql {
    ($message:literal, $details:literal) => {
        concat!(
            "SELECT r.execution_policy_version,r.experiment_variant_id,r.id, r.application_id, r.session_id, r.tenant_id, r.actor_id, r.profile_id,
                    r.profile_revision, r.credential_ref, r.status, r.failure_code, r.attention, r.input_tokens, r.output_tokens,
                    r.effective_model AS model, r.deadline_ms, r.execution_deadline_at,
                    ", $message, " AS failure_message, attempts.attempts_count,
                    trim_scale(usage.total_cost_usd)::text AS total_cost_usd,
                    CASE WHEN usage.calls = 0 THEN r.input_tokens ELSE usage.input_tokens END AS total_input_tokens,
                    CASE WHEN usage.calls = 0 THEN r.output_tokens ELSE usage.output_tokens END AS total_output_tokens,
                    CASE WHEN attempts.started_at IS NOT NULL THEN
                        floor(extract(epoch FROM (COALESCE(r.finished_at,
                            CASE WHEN r.status = 'running' THEN statement_timestamp() ELSE attempts.ended_at END)
                            - attempts.started_at)) * 1000)::bigint
                    END AS duration_ms,
                    ", crate::run::runs::reads::waiting_workflow_id!("r.tenant_id", "r.actor_id"), " AS waiting_workflow_id,
                    CASE WHEN r.status='waiting_mcp_task' THEN r.limit_wait END AS limit_wait, r.box_wait_tool_call_id IS NOT NULL AS waiting_for_box, to_jsonb(", crate::run::runs::reads::coordination_wait!(), ") AS coordination_wait, visible_pending_inputs(r.application_id,r.id) AS pending_inputs,
                    NULLIF(r.usage_observation, 'null'::jsonb) AS usage_observation,
                    r.created_at, r.updated_at, attempts.started_at, r.finished_at, r.cancel_requested_at", $details, "
             FROM selected r
             CROSS JOIN LATERAL (
                SELECT count(*) AS attempts_count, min(a.started_at) AS started_at, max(a.ended_at) AS ended_at
                FROM attempt a WHERE a.run_id = r.id
             ) attempts
             CROSS JOIN LATERAL (
                SELECT count(*) AS calls,
                    ", total_model_call_cost!(), " AS total_cost_usd,
                    CASE WHEN count(*) = count(input_tokens) THEN sum(input_tokens)::bigint END AS input_tokens,
                    CASE WHEN count(*) = count(output_tokens) THEN sum(output_tokens)::bigint END AS output_tokens,
                    CASE WHEN count(*) = count(cache_read_tokens) THEN sum(cache_read_tokens)::bigint END AS cache_read_tokens,
                    CASE WHEN count(*) = count(cache_write_tokens) THEN sum(cache_write_tokens)::bigint END AS cache_write_tokens,
                    CASE WHEN count(*) = count(reasoning_tokens) THEN sum(reasoning_tokens)::bigint END AS reasoning_tokens
                FROM operator_model_call c WHERE (c.application_id, c.run_id) = (r.application_id, r.id)
             ) usage"
        )
    };
}

pub async fn list_runs(
    pool: &PgPool,
    filter: ListAdminRunsQuery,
    limit: i32,
) -> Result<Vec<OperatorRun>, StoreError> {
    let mut query = QueryBuilder::new(select_runs!("TRUE"));
    if let Some(application_id) = filter.application_id {
        query
            .push(" AND r.application_id = ")
            .push_bind(application_id.0);
    }
    if let Some(variant) = filter.experiment_variant_id {
        query
            .push(" AND r.experiment_variant_id = ")
            .push_bind(variant);
    }
    if let Some(status) = filter.status {
        query
            .push(" AND r.status = ")
            .push_bind(DbRunStatus::from(status));
    }
    if let Some(before) = filter.before {
        query.push(" AND r.id < ").push_bind(before.0);
    }
    if let Some(after) = filter.after {
        query.push(" AND r.id > ").push_bind(after.0);
    }
    if let Some(session_id) = filter.session_id {
        query.push(" AND r.session_id = ").push_bind(session_id.0);
    }
    if let Some(profile_id) = filter.profile_id {
        query.push(" AND s.profile_id = ").push_bind(profile_id.0);
    }
    if let Some(model) = filter.model {
        query
            .push(concat!(" AND ", effective_model!(), " = "))
            .push_bind(model);
    }
    if let Some(created_from) = filter.created_from {
        query.push(" AND r.created_at >= ").push_bind(created_from);
    }
    if let Some(created_to) = filter.created_to {
        query.push(" AND r.created_at < ").push_bind(created_to);
    }
    let (selection_order, response_order) = match filter.sort {
        AdminRunSort::Newest => ("r.id DESC", "r.id DESC"),
        AdminRunSort::Cost => (
            concat!(
                "(SELECT ",
                total_model_call_cost!(),
                " FROM operator_model_call c
                   WHERE (c.application_id, c.run_id) = (r.application_id, r.id))
                 DESC NULLS LAST, r.id DESC"
            ),
            "usage.total_cost_usd DESC NULLS LAST, r.id DESC",
        ),
    };
    query
        .push(" ORDER BY ")
        .push(selection_order)
        .push(" LIMIT ")
        .push_bind(limit);
    query
        .push(") ")
        .push(operator_run_sql!("left(r.failure_message, 240)", ""))
        .push(" ORDER BY ")
        .push(response_order);
    Ok(query.build_query_as().fetch_all(pool).await?)
}

pub async fn find_run_detail(
    pool: &PgPool,
    run_id: RunId,
) -> Result<Option<OperatorRunDetail>, StoreError> {
    Ok(query_as(concat!(
        select_runs!("r.id = $1) "),
        operator_run_sql!("r.failure_message", ",
            r.provider_detail,
            (SELECT jsonb_build_object(
                'notOffered', count(*) FILTER (WHERE tool->>'reason' = 'not_offered'),
                'notPermitted', count(*) FILTER (WHERE tool->>'reason' = 'not_permitted'))
             FROM jsonb_array_elements(r.unavailable_tools) AS tools(tool)
             HAVING count(*) > 0) AS unavailable_tools,
            (SELECT jsonb_build_object('rootId',coalesce(r.execution_root_id,prior_run_root(r.application_id,r.id)),
                        'workflowId',w.id,'path',i.path)
             FROM workflow w JOIN workflow_invocation i ON (i.application_id,i.workflow_id)=(w.application_id,w.id)
             WHERE (w.application_id,w.id,w.tenant_id,w.actor_id)=(r.application_id,r.workflow_id,r.tenant_id,r.actor_id)
               AND (i.ordinal=r.workflow_step_ordinal OR (r.workflow_step_ordinal IS NULL AND i.run_id=r.id))) AS workflow_step,
            app.name AS application_name, r.snapshot_id,r.agent_identity,
            (SELECT jsonb_build_object('id',t.id,'rootId',j.id,'member',m.name,'turnsLeft',j.turns_left,
                'limits',t.limits-'credits')
             FROM team_turn x JOIN team_job j ON (j.application_id,j.id)=(x.application_id,x.root_id)
             JOIN team t ON (t.application_id,t.id)=(j.application_id,j.team_id)
             JOIN team_member m ON (m.application_id,m.session_id)=(x.application_id,x.session_id)
             WHERE (x.application_id,x.run_id,t.tenant_id,t.actor_id)=(r.application_id,r.id,r.tenant_id,r.actor_id)) AS team,
            r.attention_at, history.attempts, r.last_event_seq,
            e.type AS last_event_type, e.created_at AS last_event_at,
            r.events_purged_at IS NOT NULL AS events_purged,
            usage.cache_read_tokens, usage.cache_write_tokens, usage.reasoning_tokens,
            CASE WHEN (r.workflow_id IS NOT NULL AND r.input->>'kind'='gateway') OR EXISTS (
                SELECT FROM execution_split_child c JOIN execution_plan_attempt a
                  ON (a.application_id,a.root_id,a.group_id,a.ordinal)=(c.application_id,c.root_id,c.group_id,c.ordinal)
                WHERE (c.application_id,c.root_id,c.child_node_id)=(r.application_id,r.execution_root_id,r.id)
            ) THEN 'null'::jsonb ELSE r.input END AS input, r.instructions,
            (SELECT CASE WHEN report.type = 'files.dropped' THEN report.payload
                    ELSE report.payload->'workspaceDrops' END
             FROM run_event report
             WHERE (report.application_id, report.run_id) = (r.application_id, r.id)
               AND (report.payload ? 'workspaceDrops' OR report.type = 'files.dropped')
               AND r.events_purged_at IS NULL
             ORDER BY report.seq DESC LIMIT 1) AS workspace_drops,
            r.result"),
        " JOIN application app ON app.id = r.application_id
          LEFT JOIN run_event e
            ON (e.application_id, e.run_id, e.seq) = (r.application_id, r.id, r.last_event_seq)
          CROSS JOIN LATERAL (
            SELECT COALESCE(jsonb_agg(jsonb_build_object(
                'id', a.id, 'workerId', a.worker_id, 'startedAt', a.started_at, 'endedAt', a.ended_at,
                'outcome', CASE
                    WHEN a.ended_at IS NULL THEN NULL
                    WHEN a.fence = r.fence AND r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')
                        THEN r.status::text
                    WHEN a.fence < r.fence THEN 'superseded'
                END
            ) ORDER BY a.fence), '[]'::jsonb) AS attempts
            FROM attempt a WHERE a.run_id = r.id
          ) history"
    ))
    .bind(run_id.0)
    .fetch_optional(pool)
    .await?)
}

pub async fn request_run_cancel(
    pool: &PgPool,
    run_id: RunId,
) -> Result<Option<OperatorRun>, StoreError> {
    let mut tx = pool.begin().await?;
    let application_id: Option<Uuid> = query_scalar("SELECT application_id FROM run WHERE id = $1")
        .bind(run_id.0)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(application_id) = application_id else {
        return Ok(None);
    };

    cancel_run_in_transaction(&mut tx, ApplicationId(application_id), run_id).await?;
    let run = query_as(concat!(
        select_runs!("r.application_id = $1 AND r.id = $2) "),
        operator_run_sql!("left(r.failure_message, 240)", "")
    ))
    .bind(application_id)
    .bind(run_id.0)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(run)
}
