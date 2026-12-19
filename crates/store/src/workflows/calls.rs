//! Workflow calls are a fourth destination for the run's existing sealed checkpoint.
use super::{ActorScope, SubmitWorkflowOutcome, WorkflowStoreError as Error, admit_resolved};
use crate::{StoreError, execution::RunFence};
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId,
    v1::{SubmitWorkflowRequest, WorkflowFailure},
};
use patina_runtime::workflow::canonical_digest;
use serde_json::{Value, json};
use sqlx::{FromRow, PgPool, Postgres, Transaction, query, query_as, types::Json};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CallRefusal {
    #[error("The workflow input is invalid. Check the input schema.")]
    InvalidInput,
    #[error("The workflow is unavailable.")]
    Unavailable,
    #[error("The workflow call limit for this run has been reached.")]
    CallLimit,
    #[error("The workflow attempt limit for this run has been reached.")]
    AttemptLimit,
    #[error(transparent)]
    PlanLimitExceeded(patina_contracts::v1::PlanLimitExceeded),
    #[error("This workflow requires an available gateway grant.")]
    GatewayUnavailable,
    #[error("Insufficient credit for this workflow.")]
    Credit,
}

pub(crate) enum Start {
    Accepted,
    Refused(CallRefusal),
}

const MAX_CALLS: i64 = 16;
const MAX_ATTEMPTS: i64 = 1_000;

#[derive(FromRow)]
struct Parent {
    tenant_id: String,
    actor_id: String,
    child_deadline: DateTime<Utc>,
    execution_policy: Option<Value>,
    target: Value,
}

async fn allowance(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
) -> Result<Result<i64, CallRefusal>, Error> {
    // The park transaction already owns the parent row. Count all generations,
    // including consumed ones, so a resume cannot reset the execution ceiling.
    let (count, used): (i64, i64) = query_as(
        "SELECT count(*),coalesce(sum(reserved_attempts),0)::bigint FROM workflow_call
         WHERE application_id=$1 AND parent_run_id=$2",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .fetch_one(&mut **tx)
    .await?;
    if count >= MAX_CALLS {
        return Ok(Err(CallRefusal::CallLimit));
    }
    if used >= MAX_ATTEMPTS {
        return Ok(Err(CallRefusal::AttemptLimit));
    }
    Ok(Ok((MAX_ATTEMPTS - used).min(100)))
}

async fn parent_for_call(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    snapshot: Uuid,
    index: i32,
    digest: &str,
) -> Result<Option<Parent>, Error> {
    // Every workflow needs an absolute deadline. Without a parent clock,
    // use the tightest pinned agent profile, or one day for clockless targets.
    Ok(query_as::<_, Parent>(
        "SELECT s.tenant_id,s.actor_id,
                coalesce(r.execution_deadline_at, clock_timestamp() + coalesce((
                    SELECT min(p.deadline_ms) FROM jsonb_each(x.manifest->'targets'->$5->'targets') t
                    JOIN profile_revision p ON p.profile_id=t.value#>>'{profile,id}'
                       AND p.revision=(t.value#>>'{profile,revision}')::int
                    WHERE t.value->>'kind'='agent'
                ), 86400000) * interval '1 ms') AS child_deadline,s.execution_policy,
                x.manifest->'targets'->$5 AS target
         FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
         JOIN execution_snapshot x ON (x.application_id,x.id)=(r.application_id,r.snapshot_id)
         WHERE (r.application_id,r.id,r.fence,r.snapshot_id)=($1,$2,$3,$4)
           AND r.workflow_id IS NULL AND s.snapshot_id=x.id
           AND $5::int>=0 AND x.manifest->'targets'->$5->>'digest'=$6
           AND (r.execution_deadline_at>clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL))
           AND NOT EXISTS(SELECT FROM execution_snapshot_profile p
             WHERE (p.application_id,p.snapshot_id)=(x.application_id,x.id)
               AND NOT EXISTS(SELECT FROM application_profile a
                 WHERE (a.application_id,a.profile_id)=(p.application_id,p.profile_id)))",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(snapshot)
    .bind(index)
    .bind(digest)
    .fetch_optional(&mut **tx)
    .await?)
}

pub(crate) async fn start(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    call: Uuid,
    snapshot: Uuid,
    index: i32,
    digest: &str,
    input: &Value,
) -> Result<Start, Error> {
    let app = run.application_id;
    if patina_contracts::v1::validate_workflow_input(input).is_err() {
        return Ok(Start::Refused(CallRefusal::InvalidInput));
    }
    let Some(mut parent) = parent_for_call(tx, run, snapshot, index, digest).await? else {
        return Ok(Start::Refused(CallRefusal::Unavailable));
    };
    let attempts = match allowance(tx, run).await? {
        Ok(limit) => limit,
        Err(reason) => return Ok(Start::Refused(reason)),
    };
    let target = &mut parent.target;
    let mut wire = json!({
        "definition":{"type":"inline","definition":target["body"]},
        "input":input,
        "deadlineAt":parent.child_deadline.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
        "limits":{"maxInvocations":attempts,"maxParallel":8,"maxAttempts":1}
    });
    if let Some(policy) = parent.execution_policy {
        wire["policy"] = policy;
    }
    let request: SubmitWorkflowRequest = serde_json::from_value(wire)?;
    let pin = crate::catalog::Resolved {
        id: snapshot,
        body: serde_json::from_value(target["body"].take())?,
        identity: serde_json::from_value(target["identity"].take())?,
        targets: target["targets"].take(),
    };
    let scope = ActorScope {
        application_id: app,
        tenant_id: &parent.tenant_id,
        actor_id: &parent.actor_id,
    };
    let key = format!("workflow-call:{}:{call}", run.run_id.0);
    let child = match admit_resolved(tx, scope, &key, &request, pin, Utc::now(), Some(run)).await? {
        SubmitWorkflowOutcome::Accepted(child) => child,
        SubmitWorkflowOutcome::PlanLimitExceeded(details) => {
            return Ok(Start::Refused(CallRefusal::PlanLimitExceeded(details)));
        }
        SubmitWorkflowOutcome::GatewayUnavailable => {
            return Ok(Start::Refused(CallRefusal::GatewayUnavailable));
        }
        SubmitWorkflowOutcome::BudgetUnavailable => return Ok(Start::Refused(CallRefusal::Credit)),
        SubmitWorkflowOutcome::Invalid(_)
        | SubmitWorkflowOutcome::Catalog(crate::catalog::Refusal::Invalid) => {
            return Ok(Start::Refused(CallRefusal::InvalidInput));
        }
        _ => return Ok(Start::Refused(CallRefusal::Unavailable)),
    };
    let generation = Uuid::now_v7();
    query(
        "INSERT INTO workflow_call(application_id,parent_run_id,tool_call_id,wait_generation,child_workflow_id,target_digest,request_digest,reserved_attempts)
         SELECT $1,$2,$3,$4,$5,$6,$7,max_invocations*max_attempts FROM workflow WHERE application_id=$1 AND id=$5",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(call)
    .bind(generation)
    .bind(child.id.0)
    .bind(digest)
    .bind(canonical_digest("workflow-call/v1",&(snapshot,index,digest,input))?)
    .execute(&mut **tx)
    .await?;
    query(
        "WITH updated AS (UPDATE run SET wait_generation=$3,last_event_seq=last_event_seq+1 WHERE application_id=$1 AND id=$2 RETURNING last_event_seq)
         INSERT INTO run_event(application_id,run_id,seq,type,payload) SELECT $1,$2,last_event_seq,'workflow.call.started',$4 FROM updated",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(generation)
    .bind(json!({"workflowId":child.id,"toolCallId":call}))
    .execute(&mut **tx)
    .await?;
    Ok(Start::Accepted)
}

#[derive(FromRow)]
struct Completion {
    application_id: Uuid,
    parent_run_id: Uuid,
    tool_call_id: Uuid,
    child_workflow_id: Uuid,
    status: String,
    result: Option<Json<Value>>,
    failure: Option<Json<WorkflowFailure>>,
}

// Input resolution locks the child workflow, then its step, then the parent.
// Cancellation stops at the parent and call. No driver transaction may hold
// a parent lock while applying these requests to the child.
pub(super) async fn apply_cancellations(
    pool: &PgPool,
    app: Option<ApplicationId>,
    now: DateTime<Utc>,
    limit: u32,
) -> Result<(), Error> {
    query(
        "WITH pending AS MATERIALIZED (
            SELECT c.application_id,c.workflow_id FROM workflow_cancel_intent c
            WHERE ($1::uuid IS NULL OR c.application_id=$1)
              AND NOT EXISTS (SELECT FROM workflow w
                  WHERE (w.application_id,w.id)=(c.application_id,c.workflow_id)
                    AND NOT (w.execution_policy_version = ANY($4)))
            ORDER BY requested_at,workflow_id LIMIT $2 FOR UPDATE SKIP LOCKED
         ), locked AS (
            SELECT w.application_id,w.id FROM workflow w JOIN pending p
              ON (w.application_id,w.id)=(p.application_id,p.workflow_id)
            WHERE w.rust_owned AND w.status='running' FOR NO KEY UPDATE OF w SKIP LOCKED
         ), applied AS (
            UPDATE workflow w SET cancel_requested_at=coalesce(w.cancel_requested_at,c.requested_at),
                                  due_at=least(w.due_at,$3)
            FROM locked l JOIN workflow_cancel_intent c
              ON (l.application_id,l.id)=(c.application_id,c.workflow_id)
            WHERE (w.application_id,w.id)=(l.application_id,l.id)
            RETURNING w.application_id,w.id
         )
         DELETE FROM workflow_cancel_intent c USING pending p
         WHERE (c.application_id,c.workflow_id)=(p.application_id,p.workflow_id)
           AND ((p.application_id,p.workflow_id) IN (SELECT application_id,id FROM applied)
                OR NOT EXISTS (SELECT FROM workflow w
                    WHERE (w.application_id,w.id)=(p.application_id,p.workflow_id)
                      AND w.rust_owned AND w.status='running'))",
    )
    .bind(app.map(|a| a.0))
    .bind(i64::from(limit))
    .bind(now).bind(crate::execution::LEGACY_POLICIES)
    .execute(pool)
    .await?;
    Ok(())
}

pub(crate) async fn deliver(
    pool: &PgPool,
    app: Option<ApplicationId>,
    limit: u32,
) -> Result<(), Error> {
    let mut tx = pool.begin().await?;
    let rows = query_as::<_,Completion>(
        "SELECT c.application_id,c.parent_run_id,c.tool_call_id,coalesce(c.child_workflow_id,c.purged_workflow_id) AS child_workflow_id,
                coalesce(w.status::text,'failed') AS status,w.result,
                CASE WHEN w.id IS NULL THEN jsonb_build_object('code','internal','message','The child workflow was removed.')
                     ELSE w.failure END AS failure
         FROM workflow_call c JOIN run r
           ON (r.application_id,r.id,r.wait_generation)=(c.application_id,c.parent_run_id,c.wait_generation)
         LEFT JOIN workflow w ON (w.application_id,w.id)=(c.application_id,c.child_workflow_id)
         WHERE ($1::uuid IS NULL OR c.application_id=$1) AND c.state='waiting' AND c.member_tasks IS NULL AND w.status IS DISTINCT FROM 'running'
           AND r.execution_policy_version = ANY($3)
           AND (w.id IS NULL OR w.execution_policy_version = ANY($3))
           AND r.status='waiting_mcp_task' AND r.cancel_requested_at IS NULL
           AND ((r.execution_deadline_at>clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL)) OR (w.id IS NULL AND r.paused_budget IS NOT NULL))
         ORDER BY c.created_at LIMIT $2 FOR NO KEY UPDATE OF r,c SKIP LOCKED",
    ).bind(app.map(|a|a.0)).bind(i64::from(limit)).bind(crate::execution::LEGACY_POLICIES).fetch_all(&mut *tx).await?;
    for row in rows {
        let (a, r, call, child) = (
            row.application_id,
            row.parent_run_id,
            row.tool_call_id,
            row.child_workflow_id,
        );
        let status = super::reads::terminal(&row.status, row.result, row.failure)?;
        let sealed = crate::mcp_tasks::seal_workflow_outcome(
            ApplicationId(a),
            RunId(r),
            &serde_json::to_string(&status)?,
        )?;
        query(
            "UPDATE workflow_call SET state='ready',sealed_outcome=$3,completed_at=clock_timestamp() WHERE application_id=$1 AND parent_run_id=$2 AND tool_call_id=$4",
        ).bind(a).bind(r).bind(sealed).bind(call).execute(&mut *tx).await?;
        query(
            "WITH updated AS (UPDATE run SET last_event_seq=last_event_seq+1,
                execution_deadline_at=coalesce(execution_deadline_at,clock_timestamp()+paused_budget), paused_budget=NULL
                WHERE application_id=$1 AND id=$2 RETURNING last_event_seq)
             INSERT INTO run_event(application_id,run_id,seq,type,payload) SELECT $1,$2,last_event_seq,'workflow.call.completed',$3 FROM updated",
        )
        .bind(a)
        .bind(r)
        .bind(json!({"workflowId":child,"toolCallId":call,"status":row.status}))
        .execute(&mut *tx)
        .await?;
        crate::mcp_tasks::wake(&mut tx, ApplicationId(a), RunId(r)).await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn consume(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
) -> Result<Option<(Uuid, String, crate::mcp_tasks::WorkflowResume)>, StoreError> {
    use crate::mcp_tasks::WorkflowResume;
    if let Some((call, sealed)) = query_as(
        "SELECT c.rejected_call_id,c.sealed_rejection FROM run_agent_checkpoint c
         JOIN run r ON (r.application_id,r.id)=(c.application_id,c.run_id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running'
           AND r.lease_expires_at>clock_timestamp() AND c.rejected_call_id IS NOT NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut **tx)
    .await?
    {
        return Ok(Some((call, sealed, WorkflowResume::Rejected)));
    }
    let result = query_as(
        "UPDATE workflow_call c SET state='consumed' FROM run r
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running' AND r.lease_expires_at>clock_timestamp()
         AND (c.application_id,c.parent_run_id,c.wait_generation)=(r.application_id,r.id,r.wait_generation) AND c.state='ready'
         RETURNING c.tool_call_id,c.sealed_outcome",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut **tx)
    .await?;
    if result.is_some() {
        query("UPDATE run SET wait_generation=NULL WHERE application_id=$1 AND id=$2")
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .execute(&mut **tx)
            .await?;
    }
    Ok(result.map(|(call, sealed)| (call, sealed, WorkflowResume::Delivered)))
}

pub async fn targets(pool: &PgPool, run: RunFence) -> Result<Option<(Uuid, Value)>, StoreError> {
    Ok(query_as(
        "SELECT x.id,x.manifest->'targets' FROM run r JOIN execution_snapshot x ON (x.application_id,x.id)=(r.application_id,r.snapshot_id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.workflow_id IS NULL AND r.status='running'
         AND NOT EXISTS(SELECT FROM execution_snapshot_profile p WHERE (p.application_id,p.snapshot_id)=(x.application_id,x.id)
         AND NOT EXISTS(SELECT FROM application_profile a WHERE (a.application_id,a.profile_id)=(p.application_id,p.profile_id)))",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(pool)
    .await?)
}
