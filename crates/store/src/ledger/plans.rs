//! Storage only. No production admission path grants a planning right yet.

use std::collections::BTreeSet;

use patina_contracts::RunId;
use patina_runtime::{
    authority::Subject,
    workflow::{
        canonical_digest,
        plan::{EffectivePlan, Plan, PlanError},
    },
};
use sqlx::{
    Acquire as _, FromRow, PgConnection, PgExecutor, query, query_as, query_scalar, types::Json,
};
use uuid::Uuid;

use super::{Guard, Root, StoreError, Tx};
use crate::{
    execution::{RunFence, workflow_dispatch_allowed},
    sessions::{ActorScope, AdmissionLock, lock_application_for_admission},
};

pub struct Change {
    pub operation_key: Uuid,
    /// Zero creates the plan. Later writes replace the entire unstarted suffix.
    pub base_revision: i64,
    pub remaining: Plan,
    pub snapshot_id: Option<Uuid>,
}

#[derive(Debug, PartialEq, Eq, FromRow)]
pub struct Receipt {
    pub plan_id: Uuid,
    pub revision: i64,
    pub digest: String,
}

#[derive(Debug)]
pub enum Outcome {
    Applied(Receipt),
    Replayed(Receipt),
    NotFound,
    FenceLost,
    Closed,
    OperationConflict,
    RevisionConflict { active_revision: i64 },
    Invalid(PlanError),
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
}

/// With no revision number, read the head and its definition in one snapshot.
pub async fn by_owner<'e>(
    executor: impl PgExecutor<'e>,
    scope: ActorScope<'_>,
    owner: RunId,
    revision: Option<i64>,
) -> Result<Option<Revision>, StoreError> {
    Ok(query_as(
        "SELECT v.plan_id,v.revision,v.base_revision,v.digest,v.snapshot_id,v.definition,p.state='closed' AS closed
         FROM execution_plan p JOIN execution_root e ON (e.application_id,e.id)=(p.application_id,p.root_id)
         JOIN execution_plan_revision v ON (v.application_id,v.root_id,v.plan_id,v.revision)=
             (p.application_id,p.root_id,p.id,coalesce($5,p.active_revision))
         WHERE (p.application_id,p.owner_run_id,e.tenant_id,e.actor_id)=($1,$2,$3,$4)",
    )
    .bind(scope.application_id.0).bind(owner.0).bind(scope.tenant_id).bind(scope.actor_id).bind(revision)
    .fetch_optional(executor).await?)
}

/// The owner comes only from the fence. The caller owns the READ COMMITTED
/// transaction, including any future reservation work alongside this write.
pub async fn write(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    change: Change,
) -> Result<Outcome, StoreError> {
    if scope.application_id != owner.application_id {
        return Ok(Outcome::NotFound);
    }
    let digest = canonical_digest(
        "patina/plan-write/v1",
        &(change.base_revision, &change.remaining, change.snapshot_id),
    )?;
    let mut save = tx.begin().await?;
    let result = apply(&mut save, scope, owner, change, &digest).await;
    if matches!(result, Ok(Outcome::Applied(_))) {
        save.commit().await?;
    } else {
        save.rollback().await?;
    }
    result
}

async fn lock_owner(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
) -> Result<Option<Guard>, StoreError> {
    lock_application_for_admission(tx, scope.application_id, AdmissionLock::Shared).await?;
    let Some(root) = query_scalar(
        "SELECT e.id FROM execution_root e JOIN run r ON (r.application_id,r.execution_root_id)=(e.application_id,e.id)
         WHERE (e.application_id,e.tenant_id,e.actor_id,r.id,r.execution_node_id)=($1,$2,$3,$4,$4)
           AND e.ledger_format=2 FOR NO KEY UPDATE OF e",
    )
    .bind(scope.application_id.0).bind(scope.tenant_id).bind(scope.actor_id).bind(owner.run_id.0)
    .fetch_optional(&mut **tx).await? else {
        return Ok(None);
    };
    let guard = Guard::new(tx, Root::new(scope, root), owner.run_id.0).await?;
    Ok(guard.filter(|g| {
        matches!(
            g.authority().map(|a| &a.subject),
            Some(Subject::Agent { .. } | Subject::Member { .. })
        )
    }))
}

async fn current(
    conn: &mut PgConnection,
    guard: &Guard,
    owner: RunFence,
) -> Result<bool, StoreError> {
    Ok(query(
        "SELECT FROM run WHERE (application_id,execution_root_id,execution_node_id,id,fence)=($1,$2,$3,$3,$4)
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
    let prior = query_as::<_, (String, i64, String)>(
        "SELECT c.request_digest,c.revision,v.digest FROM execution_plan_receipt c
         JOIN execution_plan_revision v USING (application_id,root_id,plan_id,revision)
         WHERE (c.application_id,c.root_id,c.plan_id,c.operation_key)=($1,$2,$3,$4)",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(id)
    .bind(operation)
    .fetch_optional(conn)
    .await?;
    Ok(prior.map(|(stored, revision, result)| {
        if stored == digest {
            Outcome::Replayed(Receipt {
                plan_id: id,
                revision,
                digest: result,
            })
        } else {
            Outcome::OperationConflict
        }
    }))
}

async fn apply(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    change: Change,
    request_digest: &str,
) -> Result<Outcome, StoreError> {
    let Some(guard) = lock_owner(tx, scope, owner).await? else {
        return Ok(Outcome::NotFound);
    };
    if !workflow_dispatch_allowed(tx, owner).await? || !current(tx, &guard, owner).await? {
        return Ok(Outcome::FenceLost);
    }
    let root = guard.root;
    let head = query_as::<_, (Uuid, i64, bool)>(
        "SELECT id,active_revision,state='closed' FROM execution_plan
         WHERE (application_id,root_id,owner_run_id)=($1,$2,$3) FOR NO KEY UPDATE",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(owner.run_id.0)
    .fetch_optional(&mut **tx)
    .await?;

    let Change {
        operation_key,
        base_revision,
        remaining,
        snapshot_id,
    } = change;
    let (id, effective) = if let Some((id, active_revision, closed)) = head {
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
        (id, amend(tx, root, id, active_revision, remaining).await?)
    } else {
        if base_revision != 0 {
            return Ok(Outcome::NotFound);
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
    let receipt = Receipt {
        plan_id: id,
        revision,
        digest: effective
            .digest()
            .map_err(|_| StoreError::LedgerInvariant)?,
    };
    if let Some(active_revision) = advance(tx, root, owner.run_id, id, base_revision).await? {
        return Ok(Outcome::RevisionConflict { active_revision });
    }
    record_revision(tx, root, &receipt, effective.definition(), snapshot_id).await?;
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
