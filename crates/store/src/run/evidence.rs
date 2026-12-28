use crate::session::sessions::ActorScope;
use patina_contracts::{
    ApplicationId,
    v1::{ExecutionRoots, ExecutionTree},
};

use crate::{StoreError, execution::RunFence};
use sqlx::{PgPool, query};
use uuid::Uuid;

pub struct Fingerprint {
    pub digest: [u8; 32],
    pub bytes: i64,
}

pub struct ToolEvidence<'a> {
    pub name: &'a str,
    pub arguments: Fingerprint,
    pub operation: Option<&'static str>,
    pub path: Option<[u8; 32]>,
}

pub async fn start_tool(
    pool: &PgPool,
    run: RunFence,
    id: Uuid,
    delegation: Option<Uuid>,
    tool: ToolEvidence<'_>,
) -> Result<(), StoreError> {
    query("INSERT INTO run_tool_evidence
           (application_id,run_id,id,execution_root_id,execution_policy_version,attempt_id,delegation_id,name,argument_sha256,argument_bytes,operation,path_sha256,model_call_id)
           SELECT r.application_id,r.id,$4,coalesce(r.execution_root_id,prior_run_root(r.application_id,r.id)),
                  r.execution_policy_version,a.id,$5,$6,$7,$8,$9,$10,
                  (SELECT c.id FROM operator_model_call c
                   WHERE (c.application_id,c.run_id)=($1,$2) AND c.delegation_id IS NOT DISTINCT FROM $5
                   ORDER BY c.started_at DESC,c.id DESC LIMIT 1)
           FROM run r JOIN attempt a ON (a.run_id,a.fence)=(r.id,r.fence)
           WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running'
             AND a.ended_at IS NULL AND r.lease_expires_at>clock_timestamp()
           ON CONFLICT DO NOTHING")
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(id)
        .bind(delegation)
        .bind(tool.name)
        .bind(hex::encode(tool.arguments.digest))
        .bind(tool.arguments.bytes)
        .bind(tool.operation)
        .bind(tool.path.map(hex::encode))
        .execute(pool)
        .await?;
    Ok(())
}

pub struct FinishedTool {
    pub id: Uuid,
    pub status: String,
    pub result: Fingerprint,
}

pub async fn finish_tool<'e>(
    executor: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
    run: RunFence,
    tool: FinishedTool,
) -> Result<(), StoreError> {
    query("UPDATE run_tool_evidence e SET status=$5,outcome_sha256=$6,outcome_bytes=$7,finished_at=clock_timestamp()
           FROM run r WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)
           AND (e.application_id,e.run_id,e.id)=($1,$2,$4) AND e.finished_at IS NULL
           AND r.status='running' AND r.lease_expires_at>clock_timestamp()")
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .bind(tool.id)
        .bind(tool.status)
        .bind(hex::encode(tool.result.digest))
        .bind(tool.result.bytes)
        .execute(executor)
        .await?;
    Ok(())
}

pub(crate) async fn record_intervention(
    conn: &mut sqlx::PgConnection,
    run: RunFence,
    event_type: &str,
    payload: &serde_json::Value,
) -> Result<(), StoreError> {
    if event_type != "context.compacted" || payload["strategy"] != "summarized" {
        return Ok(());
    }
    query("INSERT INTO run_intervention(application_id,run_id,kind)
           VALUES ($1,$2,'context_summarized')
           ON CONFLICT (application_id,run_id,kind) DO UPDATE SET occurrences=run_intervention.occurrences+1")
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .execute(conn).await?;
    Ok(())
}

pub enum Access<'a> {
    Actor(ActorScope<'a>),
    Operator(ApplicationId),
}

pub async fn tree(
    pool: &PgPool,
    access: Access<'_>,
    root: Uuid,
) -> Result<Option<ExecutionTree>, StoreError> {
    let (app, tenant, actor) = match access {
        Access::Actor(scope) => (
            scope.application_id,
            Some(scope.tenant_id),
            Some(scope.actor_id),
        ),
        Access::Operator(app) => (app, None, None),
    };
    Ok(
        sqlx::query_scalar::<_, sqlx::types::Json<ExecutionTree>>(include_str!(
            "execution_tree.sql"
        ))
        .bind(app.0)
        .bind(root)
        .bind(tenant)
        .bind(actor)
        .fetch_optional(pool)
        .await?
        .map(|row| row.0),
    )
}

pub async fn roots(
    pool: &PgPool,
    scope: ActorScope<'_>,
    variant: &str,
    after: Option<Uuid>,
) -> Result<ExecutionRoots, StoreError> {
    let mut root_ids = sqlx::query_scalar(
        "SELECT r.id FROM run r JOIN session s ON (s.application_id,s.id)=($1,r.session_id)
         WHERE r.application_id=$1 AND (s.tenant_id,s.actor_id)=($2,$3) AND r.experiment_variant_id=$4
           AND r.execution_root_id=r.id AND r.id>$5
         UNION ALL
         SELECT id FROM workflow WHERE (application_id,tenant_id,actor_id)=($1,$2,$3)
           AND rust_owned AND experiment_variant_id=$4 AND execution_root_id=id AND id>$5
         ORDER BY id LIMIT 101")
        .bind(scope.application_id.0)
        .bind(scope.tenant_id)
        .bind(scope.actor_id)
        .bind(variant)
        .bind(after.unwrap_or_default())
        .fetch_all(pool)
        .await?;
    let next_after = if root_ids.len() > 100 {
        root_ids.pop();
        root_ids.last().copied()
    } else {
        None
    };
    Ok(ExecutionRoots {
        root_ids,
        next_after,
    })
}
