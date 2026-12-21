//! Workflow calls are a fourth destination for the run's existing sealed checkpoint.
use super::{ActorScope, SubmitWorkflowOutcome, WorkflowStoreError as Error, admit_resolved};
use crate::{StoreError, execution::RunFence};
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId,
    v1::{
        MAX_WORKFLOW_INVOCATIONS, SubmitWorkflowRequest, WorkflowDefinition, WorkflowFailure,
        WorkflowLimits,
    },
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
    #[error("The workflow would repeat a workflow or agent in this branch.")]
    Cycle,
    #[error("The remaining depth cannot fit this workflow and its steps.")]
    Depth,
    #[error("The remaining invocation budget cannot fit this workflow.")]
    Invocations,
    #[error("The remaining invocation attempts cannot cover this workflow.")]
    InvocationAttempts,
    #[error("The remaining child or descendant capacity cannot fit this workflow.")]
    Capacity,
    #[error("The caller lacks permission for this workflow or one of its steps.")]
    Authority,
    #[error(transparent)]
    PlanLimitExceeded(patina_contracts::v1::PlanLimitExceeded),
    #[error("This workflow requires an available gateway grant.")]
    GatewayUnavailable,
    #[error("The execution budget is unavailable.")]
    Budget,
}

pub(crate) enum Start {
    Accepted,
    Refused(CallRefusal),
}

const MAX_CALLS: i64 = 16;
const MAX_ATTEMPTS: i64 = 1_000;
const MAX_PER_CALL: u32 = 100;

pub(crate) fn call_limits(body: &WorkflowDefinition, allowance: Option<u32>) -> WorkflowLimits {
    let mut limits = WorkflowLimits {
        max_invocations: MAX_WORKFLOW_INVOCATIONS
            .min(allowance.unwrap_or(MAX_PER_CALL).min(MAX_PER_CALL) as usize),
        max_parallel: 8,
        max_attempts: 1,
    };
    if let Some(caps) = &body.limits {
        limits.max_invocations = limits.max_invocations.min(caps.max_invocations);
        limits.max_parallel = limits.max_parallel.min(caps.max_parallel);
    }
    limits
}

#[derive(FromRow)]
struct Parent {
    root: Option<Uuid>,
    tenant_id: String,
    actor_id: String,
    legacy_deadline: Option<DateTime<Utc>>,
}

// Both the fenced resource read and park hold the execution root. Count
// consumed and purged calls too so resuming cannot reset the allowance.
async fn remaining(
    conn: &mut sqlx::PgConnection,
    app: Uuid,
    run: Uuid,
) -> Result<(i64, i64), sqlx::Error> {
    let (count, used): (i64, i64) = query_as(
        "SELECT count(*),coalesce(sum(reserved_attempts),0)::bigint FROM workflow_call
         WHERE application_id=$1 AND parent_run_id=$2
           AND (child_workflow_id IS NOT NULL OR purged_workflow_id IS NOT NULL)",
    )
    .bind(app)
    .bind(run)
    .fetch_one(conn)
    .await?;
    Ok(((MAX_CALLS - count).max(0), (MAX_ATTEMPTS - used).max(0)))
}

#[derive(Debug)]
pub struct WorkflowCapacity {
    pub calls: i64,
    pub invocations: i64,
    pub attempts: i64,
    pub reservation_left: i64,
    pub per_call: i64,
}

pub(crate) async fn capacity(
    conn: &mut sqlx::PgConnection,
    app: Uuid,
    run: Uuid,
    work: &patina_contracts::v1::ResourceWork,
    counters: &[crate::ledger::CounterCapacity],
) -> Result<WorkflowCapacity, StoreError> {
    use crate::ledger::Dimension;
    let (local_calls, reserved_left) = remaining(conn, app, run).await?;
    let available = |dimension| {
        counters
            .iter()
            .filter(|c| c.dimension == dimension)
            .map(|c| c.available)
            .min()
            .unwrap_or(0)
    };
    let descendants = available(Dimension::Descendants);
    let mut calls = available(Dimension::WorkflowCalls)
        .min(local_calls)
        .min(available(Dimension::Children))
        .min(descendants);
    if work.remaining_depth < 1 || reserved_left == 0 {
        calls = 0;
    }
    let invocations = available(Dimension::Invocations);
    let attempts = available(Dimension::InvocationAttempts);
    // The workflow node consumes one descendant and inherits the caller's
    // child ceiling. Value-only workflows need no invocation or attempt.
    let child_ceiling = counters
        .iter()
        .find(|c| c.dimension == Dimension::Children)
        .map_or(0, |c| c.ceiling);
    let per_call = if calls == 0 || work.remaining_depth < 2 {
        0
    } else {
        i64::from(MAX_PER_CALL)
            .min(reserved_left)
            .min(child_ceiling)
            .min(descendants - 1)
            .min(invocations)
            .min(attempts)
    };
    Ok(WorkflowCapacity {
        calls,
        invocations,
        attempts,
        reservation_left: reserved_left,
        per_call,
    })
}

async fn allowance(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
) -> Result<Result<i64, CallRefusal>, Error> {
    let (calls, attempts) = remaining(tx, run.application_id.0, run.run_id.0).await?;
    if calls == 0 {
        return Ok(Err(CallRefusal::CallLimit));
    }
    if attempts == 0 {
        return Ok(Err(CallRefusal::AttemptLimit));
    }
    Ok(Ok(attempts.min(i64::from(MAX_PER_CALL))))
}

async fn parent_for_call(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    snapshot: Uuid,
    index: i32,
    digest: &str,
) -> Result<Option<(Parent, super::pins::Pin)>, Error> {
    let Some(pin) = super::pins::resolve(tx, run, snapshot, index, digest).await? else {
        return Ok(None);
    };
    // Coordinated calls take the inherited wall deadline from the new node.
    let row = query_as(
        "SELECT CASE WHEN r.execution_node_id IS NOT NULL THEN r.execution_root_id END AS root,s.tenant_id,s.actor_id,
                CASE WHEN r.execution_node_id IS NULL THEN coalesce(r.execution_deadline_at, clock_timestamp() + coalesce((
                    SELECT min(p.deadline_ms) FROM jsonb_each($5::jsonb) t
                    JOIN profile_revision p ON p.profile_id=t.value#>>'{profile,id}'
                       AND p.revision=(t.value#>>'{profile,revision}')::int
                    WHERE t.value->>'kind'='agent'
                ), 86400000) * interval '1 ms') END AS legacy_deadline
         FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
         WHERE (r.application_id,r.id,r.fence,r.snapshot_id)=($1,$2,$3,$4)
           AND (r.execution_deadline_at>clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL))",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(snapshot)
    .bind(&pin.target["targets"])
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(|parent| (parent, pin)))
}

fn legacy_request(
    body: &patina_contracts::v1::WorkflowDefinition,
    input: &Value,
    deadline: DateTime<Utc>,
    policy: Option<Value>,
    attempts: i64,
) -> Result<SubmitWorkflowRequest, Error> {
    let mut wire = json!({
        "definition":{"type":"inline","definition":body},
        "input":input,
        "deadlineAt":deadline.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
        "limits":{"maxInvocations":attempts,"maxParallel":8,"maxAttempts":1}
    });
    if let Some(policy) = policy {
        wire["policy"] = policy;
    }
    Ok(serde_json::from_value(wire)?)
}

fn nested_refusal(reason: &crate::ledger::Outcome<Vec<Uuid>>) -> CallRefusal {
    use crate::ledger::{Dimension, Outcome};
    match reason {
        Outcome::CallCycle => CallRefusal::Cycle,
        Outcome::DepthExceeded => CallRefusal::Depth,
        Outcome::AuthorityExceeded => CallRefusal::Authority,
        Outcome::AllocationExceeded(Dimension::Invocations) => CallRefusal::Invocations,
        Outcome::AllocationExceeded(Dimension::InvocationAttempts) => {
            CallRefusal::InvocationAttempts
        }
        Outcome::AllocationExceeded(Dimension::Children | Dimension::Descendants) => {
            CallRefusal::Capacity
        }
        _ => CallRefusal::Unavailable,
    }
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
    let Some((parent, mut pin)) = parent_for_call(tx, run, snapshot, index, digest).await? else {
        return Ok(Start::Refused(CallRefusal::Unavailable));
    };
    let attempts = match allowance(tx, run).await? {
        Ok(limit) => limit,
        Err(reason) => return Ok(Start::Refused(reason)),
    };
    let body = serde_json::from_value(pin.target["body"].take())?;
    let scope = ActorScope {
        application_id: app,
        tenant_id: &parent.tenant_id,
        actor_id: &parent.actor_id,
    };
    let child = if let Some(root) = parent.root {
        use crate::ledger::{self, Dimension, Outcome, Spawn, SpawnLimits, SpawnParent, Work};
        let limits = call_limits(&body, Some(u32::try_from(attempts)?));
        if let Err(details) = patina_runtime::workflow::invocation_bound(&body, &limits) {
            return Ok(Start::Refused(CallRefusal::PlanLimitExceeded(details)));
        }
        let spawn = Spawn {
            key: &call.to_string(),
            work: Work::WorkflowCall {
                snapshot,
                index,
                digest,
            },
            input,
            restrictions: &patina_runtime::authority::Restrictions::default(),
            limits: SpawnLimits {
                invocations: Some(u32::try_from(limits.max_invocations)?),
                ..SpawnLimits::default()
            },
        };
        match Box::pin(ledger::spawn_batch(
            tx,
            scope,
            root,
            SpawnParent::Run(run),
            &[spawn],
        ))
        .await?
        {
            Outcome::Applied(ids) => *ids.first().ok_or(Error::InvalidState)?,
            Outcome::InvalidLimits => return Ok(Start::Refused(CallRefusal::InvalidInput)),
            Outcome::AllocationExceeded(Dimension::WorkflowCalls) => {
                return Ok(Start::Refused(CallRefusal::CallLimit));
            }
            Outcome::AllocationExceeded(d) if d.is_budget() => {
                return Ok(Start::Refused(CallRefusal::Budget));
            }
            reason if pin.nested => return Ok(Start::Refused(nested_refusal(&reason))),
            _ => return Ok(Start::Refused(CallRefusal::Unavailable)),
        }
    } else {
        let request = legacy_request(
            &body,
            input,
            parent.legacy_deadline.ok_or(Error::InvalidState)?,
            pin.policy,
            attempts,
        )?;
        let pin = crate::catalog::Resolved {
            id: snapshot,
            body,
            identity: serde_json::from_value(pin.target["identity"].take())?,
            targets: pin.target["targets"].take(),
            has_step_workflows: false,
            requires_planning: false,
        };
        let key = format!("workflow-call:{}:{call}", run.run_id.0);
        let child =
            match admit_resolved(tx, scope, &key, &request, pin, Utc::now(), Some(run)).await? {
                SubmitWorkflowOutcome::Accepted(child) => child,
                SubmitWorkflowOutcome::PlanLimitExceeded(details) => {
                    return Ok(Start::Refused(CallRefusal::PlanLimitExceeded(details)));
                }
                SubmitWorkflowOutcome::GatewayUnavailable => {
                    return Ok(Start::Refused(CallRefusal::GatewayUnavailable));
                }
                SubmitWorkflowOutcome::BudgetUnavailable => {
                    return Ok(Start::Refused(CallRefusal::Budget));
                }
                SubmitWorkflowOutcome::Invalid(_)
                | SubmitWorkflowOutcome::Catalog(crate::catalog::Refusal::Invalid) => {
                    return Ok(Start::Refused(CallRefusal::InvalidInput));
                }
                _ => return Ok(Start::Refused(CallRefusal::Unavailable)),
            };
        child.id.0
    };
    let request_hash = canonical_digest("workflow-call/v1", &(snapshot, index, digest, input))?;
    record_call(tx, run, call, child, digest, &request_hash).await
}

async fn record_call(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    call: Uuid,
    child: Uuid,
    digest: &str,
    request_hash: &str,
) -> Result<Start, Error> {
    let app = run.application_id;
    let generation = Uuid::now_v7();
    query(
        "INSERT INTO workflow_call(application_id,parent_run_id,tool_call_id,wait_generation,child_workflow_id,target_digest,request_digest,reserved_attempts,execution_root_id,execution_node_id)
         SELECT $1,$2,$3,$4,$5,$6,$7,max_invocations*max_attempts,CASE WHEN execution_node_id IS NOT NULL THEN execution_root_id END,execution_node_id FROM workflow WHERE application_id=$1 AND id=$5",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(call)
    .bind(generation)
    .bind(child)
    .bind(digest)
    .bind(request_hash)
    .execute(&mut **tx)
    .await?;
    query(
        "WITH updated AS (UPDATE run SET wait_generation=$3,last_event_seq=last_event_seq+1 WHERE application_id=$1 AND id=$2 RETURNING last_event_seq)
         INSERT INTO run_event(application_id,run_id,seq,type,payload) SELECT $1,$2,last_event_seq,'workflow.call.started',$4 FROM updated",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(generation)
    .bind(json!({"workflowId":child,"toolCallId":call}))
    .execute(&mut **tx)
    .await?;
    Ok(Start::Accepted)
}

#[derive(FromRow)]
struct Completion {
    generation: Option<Uuid>,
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
                    AND NOT (w.execution_policy_version = ANY($4) OR (w.execution_policy_version='root-ledger-v2' AND EXISTS(
                       SELECT FROM execution_root e WHERE (e.application_id,e.id)=(w.application_id,w.execution_root_id) AND e.ledger_format=2))))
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
    let mut rows = query_as::<_,Completion>(
        "SELECT NULL::uuid AS generation,c.application_id,c.parent_run_id,c.tool_call_id,coalesce(c.child_workflow_id,c.purged_workflow_id) AS child_workflow_id,
                coalesce(w.status::text,'failed') AS status,w.result,
                CASE WHEN w.id IS NULL THEN jsonb_build_object('code','internal','message','The child workflow was removed.')
                     ELSE w.failure END AS failure
         FROM workflow_call c JOIN run r
           ON (r.application_id,r.id,r.wait_generation)=(c.application_id,c.parent_run_id,c.wait_generation)
         LEFT JOIN workflow w ON (w.application_id,w.id)=(c.application_id,c.child_workflow_id)
         WHERE ($1::uuid IS NULL OR c.application_id=$1) AND c.state='waiting'
           AND (c.child_workflow_id IS NOT NULL OR c.purged_workflow_id IS NOT NULL)
           AND w.status IS DISTINCT FROM 'running'
           AND r.execution_policy_version = ANY($3)
           AND (w.id IS NULL OR w.execution_policy_version = ANY($3))
           AND r.status='waiting_mcp_task' AND r.cancel_requested_at IS NULL
           AND ((r.execution_deadline_at>clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL)) OR (w.id IS NULL AND r.paused_budget IS NOT NULL))
         ORDER BY c.created_at LIMIT $2 FOR NO KEY UPDATE OF r,c SKIP LOCKED",
    ).bind(app.map(|a|a.0)).bind(i64::from(limit)).bind(crate::execution::LEGACY_POLICIES).fetch_all(&mut *tx).await?;
    // Acquire the root first for coordinated calls. SKIP LOCKED keeps
    // concurrent delivery and cancellation from waiting in opposite orders.
    rows.extend(query_as::<_,Completion>(
        "SELECT c.wait_generation AS generation,c.application_id,c.parent_run_id,c.tool_call_id,
                w.id AS child_workflow_id,w.status::text AS status,w.result,w.failure
         FROM workflow_call c JOIN execution_root e ON (e.application_id,e.id)=(c.application_id,c.execution_root_id)
         JOIN run r ON (r.application_id,r.execution_root_id,r.id,r.wait_generation)=(e.application_id,e.id,c.parent_run_id,c.wait_generation)
         JOIN workflow w ON (w.application_id,w.execution_root_id,w.execution_node_id,w.id)=(e.application_id,e.id,c.execution_node_id,c.child_workflow_id)
         WHERE ($1::uuid IS NULL OR c.application_id=$1) AND c.state='waiting' AND c.child_workflow_id IS NOT NULL
           AND w.status<>'running' AND e.ledger_format=2 AND e.state='open' AND execution_spend_limit(e.application_id,e.id) IS NULL
           AND r.status='waiting_mcp_task' AND r.cancel_requested_at IS NULL
         ORDER BY c.created_at LIMIT $2 FOR NO KEY UPDATE OF e SKIP LOCKED")
        .bind(app.map(|a|a.0)).bind(i64::from(limit)).fetch_all(&mut *tx).await?);
    for row in rows {
        let (a, r, call, child) = (
            row.application_id,
            row.parent_run_id,
            row.tool_call_id,
            row.child_workflow_id,
        );
        if let Some(generation) = row.generation {
            let Some(guard) =
                crate::ledger::Guard::lock(&mut tx, ApplicationId(a), RunId(r)).await?
            else {
                continue;
            };
            if !guard
                .wake_call(&mut tx, call, generation, Some(child))
                .await?
            {
                continue;
            }
        }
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
) -> Result<Option<(Uuid, String, crate::mcp_tasks::WorkflowResume, bool)>, StoreError> {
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
        return Ok(Some((call, sealed, WorkflowResume::Rejected, false)));
    }
    let Some((call, sealed, replay_required, missing_fence)) = query_as(
        "UPDATE workflow_call c SET state='consumed' FROM run r
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running' AND r.lease_expires_at>clock_timestamp()
         AND (c.application_id,c.parent_run_id,c.wait_generation)=(r.application_id,r.id,r.wait_generation) AND c.state='ready'
         RETURNING c.tool_call_id,c.sealed_outcome,
                   c.split_group_id IS NOT NULL OR (c.child_workflow_id IS NOT NULL AND EXISTS (
                       SELECT FROM execution_root e WHERE (e.application_id,e.id)=(c.application_id,c.execution_root_id)
                         AND e.requires_nested_workflow)),
                   r.durable_fence IS DISTINCT FROM r.fence",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut **tx)
    .await? else {
        return Ok(None);
    };
    if replay_required && missing_fence {
        return Err(StoreError::LedgerInvariant);
    }
    query("UPDATE run SET wait_generation=NULL WHERE application_id=$1 AND id=$2")
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .execute(&mut **tx)
        .await?;
    Ok(Some((
        call,
        sealed,
        WorkflowResume::Delivered,
        replay_required,
    )))
}

pub async fn targets(pool: &PgPool, run: RunFence) -> Result<Option<(Uuid, Value)>, StoreError> {
    Ok(super::pins::caller(pool, run)
        .await?
        .and_then(super::pins::Pins::into_targets))
}
