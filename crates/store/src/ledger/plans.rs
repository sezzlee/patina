//! Plan revisions and reservations belong to the run identified by the live fence.

pub mod reads;
mod recovery;
pub use recovery::{SourceOperation, WriteDisposition, source_operations};
mod stages;
pub use stages::{Attempt, Evaluation, cancel_stage, evaluate, start};

use std::collections::BTreeSet;

use patina_contracts::RunId;
use patina_runtime::workflow::{
    canonical_digest,
    plan::{EffectivePlan, Plan, PlanError},
};
use sqlx::{
    Acquire as _, FromRow, PgConnection, PgExecutor, query, query_as, query_scalar, types::Json,
};
use uuid::Uuid;

use super::{Amounts, Dimension, Guard, Root, StoreError, Tx, capacity::Demand};
use crate::{
    execution::RunFence,
    sessions::{ActorScope, AdmissionLock, lock_application_for_admission},
};

pub struct Change {
    pub operation_key: Uuid,
    /// Zero creates the plan. Later writes replace the entire unstarted suffix.
    pub base_revision: i64,
    pub started_stages: i64,
    pub remaining: Plan,
    pub snapshot_id: Option<Uuid>,
}

#[derive(Debug, PartialEq, Eq, FromRow)]
pub struct Receipt {
    pub plan_id: Uuid,
    pub revision: i64,
    pub digest: String,
    /// The frontier at acceptance, preserved even when the response is replayed.
    pub started_stages: i64,
}

#[derive(Debug)]
pub enum Outcome {
    Applied(Receipt),
    Replayed(Receipt),
    NotFound,
    FenceLost,
    AuthorityExceeded,
    CallCycle,
    Closed,
    OperationConflict,
    RevisionConflict { active_revision: i64 },
    FrontierChanged { started_stages: i64 },
    Invalid(PlanError),
    AllocationExceeded(Dimension),
    DepthExceeded,
    Overflow,
}

#[derive(FromRow)]
pub struct Revision {
    #[sqlx(flatten)]
    pub receipt: Receipt,
    pub base_revision: i64,
    pub snapshot_id: Option<Uuid>,
    #[sqlx(json)]
    pub definition: Plan,
    pub closed: bool,
    /// Unstarted stages of the final revision, in definition order.
    pub abandoned_stages: Vec<String>,
}

/// With no revision number, read the head and its definition in one snapshot.
pub async fn by_owner<'e>(
    executor: impl PgExecutor<'e>,
    scope: ActorScope<'_>,
    owner: RunId,
    revision: Option<i64>,
) -> Result<Option<Revision>, StoreError> {
    Ok(query_as(
        "SELECT v.plan_id,v.revision,v.base_revision,v.digest,v.snapshot_id,v.definition,p.state='closed' AS closed,
             ARRAY(SELECT stage->>'id' FROM jsonb_array_elements(v.definition->'stages') WITH ORDINALITY AS d(stage,pos)
                   WHERE p.state='closed' AND v.revision=p.active_revision AND NOT EXISTS (
                       SELECT FROM execution_plan_stage s
                       WHERE (s.application_id,s.root_id,s.plan_id,s.stage_id)=(p.application_id,p.root_id,p.id,stage->>'id'))
                   ORDER BY pos) AS abandoned_stages,
             (SELECT count(*) FROM execution_plan_stage s
              WHERE (s.application_id,s.root_id,s.plan_id)=(v.application_id,v.root_id,v.plan_id)
                AND s.revision<v.revision) AS started_stages
         FROM execution_plan p JOIN execution_root e ON (e.application_id,e.id)=(p.application_id,p.root_id)
         JOIN execution_plan_revision v ON (v.application_id,v.root_id,v.plan_id,v.revision)=
             (p.application_id,p.root_id,p.id,coalesce($5,p.active_revision))
         WHERE (p.application_id,p.owner_run_id,e.tenant_id,e.actor_id)=($1,$2,$3,$4)",
    )
    .bind(scope.application_id.0).bind(owner.0).bind(scope.tenant_id).bind(scope.actor_id).bind(revision)
    .fetch_optional(executor).await?)
}

/// The owner comes only from the fence. The caller owns the READ COMMITTED
/// transaction. The savepoint keeps the head, receipt and reservations atomic.
pub async fn write(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    change: Change,
) -> Result<Outcome, StoreError> {
    if scope.application_id != owner.application_id {
        return Ok(Outcome::NotFound);
    }
    let request = (change.base_revision, &change.remaining, change.snapshot_id);
    // Preserve the original receipt encoding for writes before any stage starts.
    let digest = if change.started_stages == 0 {
        canonical_digest("patina/plan-write/v1", &request)?
    } else {
        canonical_digest("patina/plan-write/v2", &(request, change.started_stages))?
    };
    let mut save = tx.begin().await?;
    let result = apply(&mut save, scope, owner, change, &digest).await;
    if matches!(result, Ok(Outcome::Applied(_))) {
        save.commit().await?;
    } else {
        save.rollback().await?;
        if let Err(StoreError::Query(sqlx::Error::Database(error))) = &result
            && error.code().as_deref() == Some("22003")
        {
            return Ok(Outcome::Overflow);
        }
    }
    result
}

async fn lock_owner(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    mode: AdmissionLock,
    children: Option<&str>,
) -> Result<Option<(Guard, bool)>, StoreError> {
    lock_application_for_admission(tx, scope.application_id, mode).await?;
    let Some((root, metered, workflow)) = query_as::<_, (Uuid, bool, Option<Uuid>)>(
        "SELECT e.id,e.period_start IS NOT NULL,r.workflow_id
         FROM execution_root e JOIN run r ON (r.application_id,r.execution_root_id)=(e.application_id,e.id)
         WHERE (e.application_id,e.tenant_id,e.actor_id,r.id,r.execution_node_id)=($1,$2,$3,$4,$4)
           AND e.ledger_format=2 FOR NO KEY UPDATE OF e",
    )
    .bind(scope.application_id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(owner.run_id.0)
    .fetch_optional(&mut **tx)
    .await? else {
        return Ok(None);
    };
    let root = Root::new(scope, root);
    let path = root.lock_path(tx, owner.run_id.0, children).await?;
    if path.is_empty() {
        return Ok(None);
    }
    let guard = Guard { root, path };
    if let Some(id) = workflow {
        crate::mcp_tasks::lock_input_workflow(tx, scope.application_id, owner.run_id).await?;
        query(
            "SELECT FROM workflow_invocation WHERE (application_id,workflow_id,run_id)=($1,$2,$3)
             FOR SHARE",
        )
        .bind(scope.application_id.0)
        .bind(id)
        .bind(owner.run_id.0)
        .execute(&mut **tx)
        .await?;
    }
    Ok(Some((guard, metered)))
}

async fn current(
    conn: &mut PgConnection,
    guard: &Guard,
    owner: RunFence,
) -> Result<bool, StoreError> {
    Ok(query(
        "SELECT FROM run r WHERE (application_id,execution_root_id,execution_node_id,id,fence)=($1,$2,$3,$3,$4)
           AND durable_fence=fence AND wait_generation IS NULL
           AND (r.workflow_id IS NULL OR EXISTS (
               SELECT FROM workflow w JOIN workflow_invocation i ON (i.application_id,i.workflow_id)=(w.application_id,w.id)
               WHERE (w.application_id,w.id,i.run_id)=(r.application_id,r.workflow_id,r.id)
                 AND w.status='running' AND w.cancel_requested_at IS NULL AND i.status='running'
                 AND workflow_deadline(w.deadline_at,w.paused_budget,clock_timestamp())>clock_timestamp()
                 AND NOT workflow_cancel_pending(w.application_id,w.id)
                 AND NOT EXISTS (SELECT FROM workflow_call c
                     WHERE (c.application_id,c.child_workflow_id)=(w.application_id,w.id) AND c.state<>'waiting')))
           AND status='running' AND lease_expires_at>clock_timestamp() AND cancel_requested_at IS NULL
           AND (execution_deadline_at IS NULL OR execution_deadline_at>clock_timestamp()) FOR NO KEY UPDATE",
    )
    .bind(guard.root.app).bind(guard.root.id).bind(owner.run_id.0).bind(owner.fence)
    .fetch_optional(&mut *conn).await?.is_some() && guard.permits(conn, owner).await?)
}

async fn replay(
    conn: &mut PgConnection,
    root: Root,
    id: Uuid,
    operation: Uuid,
    digest: &str,
) -> Result<Option<Outcome>, StoreError> {
    let prior = query_as::<_, (String, i64, String, i64)>(
        "SELECT c.request_digest,c.revision,v.digest,
             (SELECT count(*) FROM execution_plan_stage s
              WHERE (s.application_id,s.root_id,s.plan_id)=(c.application_id,c.root_id,c.plan_id)
                AND s.revision<c.revision)
         FROM execution_plan_receipt c
         JOIN execution_plan_revision v USING (application_id,root_id,plan_id,revision)
         WHERE (c.application_id,c.root_id,c.plan_id,c.operation_key)=($1,$2,$3,$4)",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(id)
    .bind(operation)
    .fetch_optional(conn)
    .await?;
    Ok(prior.map(|(stored, revision, result, started_stages)| {
        if stored == digest {
            Outcome::Replayed(Receipt {
                plan_id: id,
                revision,
                digest: result,
                started_stages,
            })
        } else {
            Outcome::OperationConflict
        }
    }))
}

async fn lock_head(
    conn: &mut PgConnection,
    root: Root,
    owner: RunId,
) -> Result<Option<(Uuid, i64, bool, i16)>, StoreError> {
    Ok(query_as(
        "SELECT id,active_revision,state='closed',amendment_limit FROM execution_plan
         WHERE (application_id,root_id,owner_run_id)=($1,$2,$3) FOR NO KEY UPDATE",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(owner.0)
    .fetch_optional(conn)
    .await?)
}

async fn apply(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    change: Change,
    request_digest: &str,
) -> Result<Outcome, StoreError> {
    let Some((guard, metered)) = lock_owner(tx, scope, owner, AdmissionLock::Shared, None).await?
    else {
        return Ok(Outcome::NotFound);
    };
    if !guard.owns_plan() {
        return Ok(Outcome::AuthorityExceeded);
    }
    if !current(tx, &guard, owner).await? {
        return Ok(Outcome::FenceLost);
    }
    let root = guard.root;
    let head = lock_head(tx, root, owner.run_id).await?;
    let Change {
        operation_key,
        base_revision,
        started_stages,
        remaining,
        snapshot_id,
    } = change;
    let (id, effective) = if let Some((id, active_revision, closed, allowance)) = head {
        // A lost response can be retried after later amendments, even after closure.
        if let Some(outcome) = replay(tx, root, id, operation_key, request_digest).await? {
            return Ok(outcome);
        }
        if closed {
            return Ok(Outcome::Closed);
        }
        if active_revision != base_revision {
            return Ok(Outcome::RevisionConflict { active_revision });
        }
        let actual: i64 = query_scalar(
            "SELECT count(*) FROM execution_plan_stage WHERE (application_id,root_id,plan_id)=($1,$2,$3)"
        ).bind(root.app).bind(root.id).bind(id).fetch_one(&mut **tx).await?;
        if actual != started_stages {
            return Ok(Outcome::FrontierChanged {
                started_stages: actual,
            });
        }
        if active_revision > i64::from(allowance) {
            return Ok(Outcome::AllocationExceeded(Dimension::Amendments));
        }
        (id, amend(tx, root, id, active_revision, remaining).await?)
    } else {
        if base_revision != 0 {
            return Ok(Outcome::NotFound);
        }
        if started_stages != 0 {
            return Ok(Outcome::FrontierChanged { started_stages: 0 });
        }
        (Uuid::now_v7(), remaining.validate(&BTreeSet::new()))
    };
    let effective = match effective {
        Ok(plan) => plan,
        Err(error) => return Ok(Outcome::Invalid(error)),
    };
    let Some(revision) = base_revision.checked_add(1) else {
        return Ok(Outcome::Overflow);
    };
    if let Some(snapshot) = snapshot_id
        && query("SELECT FROM execution_snapshot WHERE (application_id,id)=($1,$2) FOR KEY SHARE")
            .bind(root.app)
            .bind(snapshot)
            .fetch_optional(&mut **tx)
            .await?
            .is_none()
    {
        return Ok(Outcome::NotFound);
    }
    if metered
        && !effective.remaining().is_empty()
        && root.credit_revoked(tx, scope.tenant_id).await?
    {
        return Ok(Outcome::AllocationExceeded(Dimension::Credit));
    }
    if let Some(reason) = check_plan(tx, &guard, id, &effective).await? {
        return Ok(reason);
    }
    let receipt = Receipt {
        plan_id: id,
        revision,
        started_stages,
        digest: effective
            .digest()
            .map_err(|_| StoreError::LedgerInvariant)?,
    };
    if let Some(active_revision) = advance(tx, root, owner.run_id, id, base_revision).await? {
        return Ok(Outcome::RevisionConflict { active_revision });
    }
    record_revision(tx, root, &receipt, effective.definition(), snapshot_id).await?;
    replace(tx, &guard, id, &effective).await?;
    root.advance(tx).await?;
    query("INSERT INTO execution_plan_receipt(application_id,root_id,plan_id,operation_key,request_digest,revision)
           VALUES ($1,$2,$3,$4,$5,$6)")
        .bind(root.app).bind(root.id).bind(id).bind(operation_key).bind(request_digest).bind(revision)
        .execute(&mut **tx).await?;
    if !current(tx, &guard, owner).await? {
        return Ok(Outcome::FenceLost);
    }
    Ok(Outcome::Applied(receipt))
}

// The deferred head FK lets us claim the revision before inserting its contents.
async fn advance(
    conn: &mut PgConnection,
    root: Root,
    owner: RunId,
    id: Uuid,
    base_revision: i64,
) -> Result<Option<i64>, StoreError> {
    if base_revision == 0 {
        query(
            "INSERT INTO execution_plan(application_id,root_id,id,owner_node_id,owner_run_id)
               VALUES ($1,$2,$3,$4,$4)",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(id)
        .bind(owner.0)
        .execute(conn)
        .await?;
        return Ok(None);
    }
    let changed = query(
        "UPDATE execution_plan SET active_revision=active_revision+1
         WHERE (application_id,root_id,id,active_revision)=($1,$2,$3,$4) AND state='open'",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(id)
    .bind(base_revision)
    .execute(&mut *conn)
    .await?;
    if changed.rows_affected() == 1 {
        return Ok(None);
    }
    Ok(Some(query_scalar(
        "SELECT active_revision FROM execution_plan WHERE (application_id,root_id,id)=($1,$2,$3)",
    ).bind(root.app).bind(root.id).bind(id).fetch_one(conn).await?))
}

async fn amend(
    conn: &mut PgConnection,
    root: Root,
    id: Uuid,
    revision: i64,
    remaining: Plan,
) -> Result<Result<EffectivePlan, PlanError>, StoreError> {
    let Json(definition) = query_scalar::<_, Json<Plan>>(
        "SELECT definition FROM execution_plan_revision
         WHERE (application_id,root_id,plan_id,revision)=($1,$2,$3,$4)",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(id)
    .bind(revision)
    .fetch_one(&mut *conn)
    .await?;
    let steps = query_as::<_, (String, bool, bool)>(
        "SELECT step_id,retired,started_revision IS NOT NULL FROM execution_plan_step
         WHERE (application_id,root_id,plan_id)=($1,$2,$3) ORDER BY step_id FOR NO KEY UPDATE",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(id)
    .fetch_all(conn)
    .await?;
    let mut retired = BTreeSet::new();
    let mut frozen = BTreeSet::new();
    for (step, removed, started) in steps {
        if removed {
            retired.insert(step);
        } else if started {
            frozen.insert(step);
        }
    }
    let active = definition
        .validate(&retired)
        .map_err(|_| StoreError::LedgerInvariant)?;
    Ok(active.amend(&frozen, remaining, &retired))
}

async fn record_revision(
    conn: &mut PgConnection,
    root: Root,
    receipt: &Receipt,
    definition: &Plan,
    snapshot: Option<Uuid>,
) -> Result<(), StoreError> {
    query(
        "INSERT INTO execution_plan_revision(application_id,root_id,plan_id,revision,base_revision,
              format_version,definition,digest,snapshot_id) VALUES ($1,$2,$3,$4,$4-1,$5,$6,$7,$8)",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(receipt.plan_id)
    .bind(receipt.revision)
    .bind(i16::from(definition.format_version))
    .bind(Json(definition))
    .bind(&receipt.digest)
    .bind(snapshot)
    .execute(&mut *conn)
    .await?;

    let (ids, kinds): (Vec<_>, Vec<_>) = definition
        .stages
        .iter()
        .flat_map(|stage| {
            std::iter::once((&stage.id, "stage"))
                .chain(stage.tasks.iter().map(|task| (&task.id, "task")))
        })
        .unzip();
    query("UPDATE execution_plan_step SET retired=true WHERE (application_id,root_id,plan_id)=($1,$2,$3)
           AND NOT retired AND step_id<>ALL($4)")
        .bind(root.app).bind(root.id).bind(receipt.plan_id).bind(&ids).execute(&mut *conn).await?;
    query("INSERT INTO execution_plan_step(application_id,root_id,plan_id,first_revision,step_id,kind)
           SELECT $1,$2,$3,$4,id,kind FROM unnest($5::text[],$6::text[]) AS steps(id,kind)
           ON CONFLICT (application_id,root_id,plan_id,step_id) DO NOTHING")
        .bind(root.app).bind(root.id).bind(receipt.plan_id).bind(receipt.revision)
        .bind(&ids).bind(&kinds).execute(conn).await?;
    Ok(())
}

async fn check_targets(
    conn: &mut PgConnection,
    guard: &Guard,
    plan: &EffectivePlan,
) -> Result<Option<Outcome>, StoreError> {
    let tasks = plan.remaining().iter().flat_map(|s| &s.tasks);
    let names = tasks
        .clone()
        .map(|t| t.agent.as_str())
        .collect::<BTreeSet<_>>();
    let root = guard.root;
    let children = query_scalar::<_, serde_json::Value>(
        "SELECT coalesce(s.agent_body#>'{tools,children}','[]'::jsonb) FROM session s JOIN run r
        ON (r.application_id,r.session_id)=(s.application_id,s.id)
        WHERE (r.application_id,r.execution_root_id,r.id)=($1,$2,$3)",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(guard.node().id)
    .fetch_one(&mut *conn)
    .await?;
    let allowed = super::authority::Target::planning_children(
        conn,
        root.app,
        guard.authority().ok_or(StoreError::LedgerInvariant)?,
        &children,
        Some(&names),
    )
    .await?;
    for task in tasks {
        let Some(subject) = allowed.get(&task.agent) else {
            return Ok(Some(Outcome::Invalid(PlanError::MissingTarget(
                task.id.clone(),
            ))));
        };
        if guard
            .path
            .iter()
            .filter_map(|node| node.binding.as_ref())
            .any(|a| a.subject.repeats(subject))
        {
            return Ok(Some(Outcome::CallCycle));
        }
    }
    Ok(None)
}

async fn check_plan(
    conn: &mut PgConnection,
    guard: &Guard,
    id: Uuid,
    plan: &EffectivePlan,
) -> Result<Option<Outcome>, StoreError> {
    let required = plan.requirements();
    if required.children == 0 {
        return Ok(None);
    }
    if let Some(refusal) = check_targets(conn, guard, plan).await? {
        return Ok(Some(refusal));
    }
    if guard.credit_blocked() {
        return Ok(Some(Outcome::AllocationExceeded(Dimension::Credit)));
    }
    let Some(depth) = i32::try_from(required.depth)
        .ok()
        .and_then(|d| guard.node().depth.checked_add(d))
    else {
        return Ok(Some(Outcome::Overflow));
    };
    if guard.path.iter().any(|n| n.depth_ceiling < depth) {
        return Ok(Some(Outcome::DepthExceeded));
    }
    let (Ok(children), Ok(descendants), Some(calls)) = (
        i64::try_from(required.children),
        i64::try_from(required.descendants),
        required
            .children
            .checked_add(required.stages)
            .and_then(|n| i64::try_from(n).ok()),
    ) else {
        return Ok(Some(Outcome::Overflow));
    };
    let totals = Amounts::from([
        (Dimension::Children, children),
        (Dimension::Descendants, descendants),
    ]);
    if let Some(limit) = guard
        .check_counters(conn, &totals, Demand::Replacement(id))
        .await?
    {
        return Ok(Some(Outcome::AllocationExceeded(limit)));
    }
    Ok(guard
        .root
        .model_limit(conn, Some(id), calls)
        .await?
        .map(Outcome::AllocationExceeded))
}

async fn replace(
    conn: &mut PgConnection,
    guard: &Guard,
    id: Uuid,
    plan: &EffectivePlan,
) -> Result<(), StoreError> {
    let root = guard.root;
    let lineage: Vec<_> = guard.path.iter().map(|n| n.id).collect();
    let stages: Vec<_> = plan.remaining().iter().map(|s| &s.id).collect();
    let widths = plan
        .remaining()
        .iter()
        .map(|s| i16::try_from(s.tasks.len()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| StoreError::LedgerInvariant)?;
    query(
        "DELETE FROM execution_plan_reservation WHERE (application_id,root_id,plan_id)=($1,$2,$3)",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(id)
    .execute(&mut *conn)
    .await?;
    query("INSERT INTO execution_plan_reservation(application_id,root_id,plan_id,stage_id,ordinal,tasks,lineage)
           SELECT $1,$2,$3,stage,pos-1,width,$6 FROM unnest($4::text[],$5::smallint[]) WITH ORDINALITY AS s(stage,width,pos)")
        .bind(root.app).bind(root.id).bind(id).bind(stages).bind(widths).bind(lineage).execute(conn).await?;
    Ok(())
}
