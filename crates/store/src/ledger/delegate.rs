//! The inline child owns a ledger identity but no run, lease or queue entry.
//! Position zero holds the parent's usage before this call. Subsequent entries
//! are the private inputs that cannot be reconstructed from provider decisions.
use super::{
    Dimension, Guard, Outcome, ResultOf, Spawn, SpawnLimits, SpawnParent, StoreError, Transition,
    Tx, Work, spawn_batch,
};
use crate::{
    evidence::{FinishedTool, finish_tool},
    execution::RunFence,
    run_steps::{AppendStep, StepKind, append_locked},
    sessions::ActorScope,
};
use patina_runtime::authority::{Restrictions, Right};
use serde_json::{Value, json};
use sqlx::{PgPool, query, query_as, query_scalar};
use uuid::Uuid;

pub struct Continuation {
    pub node: Uuid,
    pub reporting: bool,
    pub steps: Vec<Vec<u8>>,
}

async fn active(tx: &mut Tx<'_>, run: RunFence, node: Uuid) -> ResultOf<Guard> {
    let Some(owner) = Guard::for_fence(tx, run).await? else {
        return Ok(Outcome::NotFound);
    };
    let Some(child) = Guard::new(tx, owner.root, node).await? else {
        return Ok(Outcome::NotFound);
    };
    if !child.shared() || !child.node().delegated || child.node().run_id != Some(run.run_id.0) {
        return Ok(Outcome::NotFound);
    }
    // The child's path includes the owning run and all of its ancestors.
    if child.deadline(tx).await?.is_none() {
        return Ok(Outcome::Stopped);
    }
    if !owner
        .node()
        .owns(i64::from(run.fence), owner.root.sample(tx).await?.now)
        || query(
            "SELECT FROM run WHERE (application_id,id,fence)=($1,$2,$3)
        AND status='running' AND lease_expires_at>clock_timestamp() AND cancel_requested_at IS NULL
        FOR NO KEY UPDATE",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_optional(&mut **tx)
        .await?
        .is_none()
    {
        return Ok(Outcome::FenceLost);
    }
    Ok(Outcome::Applied(child))
}

pub async fn open(
    pool: &PgPool,
    run: RunFence,
    call: &str,
    input: &Value,
    usage: &[u8],
    masked: &str,
) -> ResultOf<Continuation> {
    let mut tx = pool.begin().await?;
    let Some((root, tenant, actor)) = query_as::<_, (Uuid, String, String)>(
        "SELECT e.id,e.tenant_id,e.actor_id FROM run r JOIN execution_root e
         ON (e.application_id,e.id)=(r.application_id,r.execution_root_id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND e.ledger_format=2",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(Outcome::FenceLost);
    };
    let scope = ActorScope {
        application_id: run.application_id,
        tenant_id: &tenant,
        actor_id: &actor,
    };
    let request = Spawn {
        key: &format!("delegate:{call}"),
        work: Work::Delegate,
        input,
        restrictions: &Restrictions::default(),
        limits: SpawnLimits::default(),
    };
    let (ids, fresh) =
        match spawn_batch(&mut tx, scope, root, SpawnParent::Run(run), &[request]).await? {
            Outcome::Applied(ids) => (ids, true),
            Outcome::Replayed(ids) => (ids, false),
            other => return other.refusal(),
        };
    let [node] = ids[..] else {
        return Err(StoreError::LedgerInvariant);
    };
    // A receipt survives fence changes. It never confers the old fence's authority.
    let guard = match active(&mut tx, run, node).await? {
        Outcome::Applied(guard) => guard,
        other => return other.refusal(),
    };
    if guard.credit_blocked() {
        return Ok(Outcome::AllocationExceeded(Dimension::Credit));
    }
    if fresh {
        let until = guard
            .path
            .get(1)
            .and_then(|owner| owner.slot_expires_at)
            .ok_or(StoreError::LedgerInvariant)?;
        let claim = Transition::Claim {
            fence: i64::from(run.fence),
            until,
            prepared: None,
        };
        match guard.apply(&mut tx, claim).await? {
            Outcome::Applied(()) => {}
            other => return other.refusal(),
        }
        insert(&mut tx, &guard, 0, usage).await?;
        event(
            &mut tx,
            run,
            "tool.requested",
            &json!({"toolCallId":node,"name":"delegate","input":masked}),
        )
        .await?;
        event(
            &mut tx,
            run,
            "subagent.started",
            &json!({"toolCallId":node,"executionNodeId":node}),
        )
        .await?;
    }
    let steps = query_scalar(
        "SELECT payload FROM execution_delegate_step
        WHERE (application_id,root_id,node_id)=($1,$2,$3) ORDER BY position",
    )
    .bind(run.application_id.0)
    .bind(root)
    .bind(node)
    .fetch_all(&mut *tx)
    .await?;
    let reporting = guard
        .authority()
        .is_some_and(|a| a.permissions.rights.contains(&Right::Diagnose));
    let saved = Continuation {
        node,
        reporting,
        steps,
    };
    tx.commit().await?;
    Ok(if fresh {
        Outcome::Applied(saved)
    } else {
        Outcome::Replayed(saved)
    })
}

async fn insert(
    tx: &mut Tx<'_>,
    guard: &Guard,
    position: i32,
    payload: &[u8],
) -> Result<(), StoreError> {
    query(
        "INSERT INTO execution_delegate_step(application_id,root_id,node_id,position,payload)
        VALUES ($1,$2,$3,$4,$5)",
    )
    .bind(guard.root.app)
    .bind(guard.root.id)
    .bind(guard.node().id)
    .bind(position)
    .bind(payload)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn check(pool: &PgPool, run: RunFence, node: Uuid) -> ResultOf<()> {
    let mut tx = pool.begin().await?;
    match active(&mut tx, run, node).await? {
        Outcome::Applied(guard) if guard.credit_blocked() => {
            Ok(Outcome::AllocationExceeded(Dimension::Credit))
        }
        Outcome::Applied(_) => Ok(Outcome::Applied(())),
        other => other.refusal(),
    }
}

/// Record a completed read even if a sibling exhausted the pool during the
/// read. Its evidence and replay block become durable together.
pub async fn append(
    pool: &PgPool,
    run: RunFence,
    node: Uuid,
    position: i32,
    payload: &[u8],
    tool: Option<FinishedTool>,
) -> ResultOf<()> {
    let mut tx = pool.begin().await?;
    match active(&mut tx, run, node).await? {
        Outcome::Applied(guard) => insert(&mut tx, &guard, position, payload).await?,
        other => return other.refusal(),
    }
    if let Some(tool) = tool {
        finish_tool(&mut *tx, run, tool).await?;
    }
    tx.commit().await?;
    Ok(Outcome::Applied(()))
}

async fn event(
    tx: &mut Tx<'_>,
    run: RunFence,
    kind: &str,
    payload: &Value,
) -> Result<(), StoreError> {
    query(
        "WITH allocated AS (
        UPDATE run SET last_event_seq=last_event_seq+1,updated_at=clock_timestamp()
        WHERE (application_id,id,fence)=($1,$2,$3) RETURNING last_event_seq)
        INSERT INTO run_event(application_id,run_id,seq,type,payload)
        SELECT $1,$2,last_event_seq,$4,$5 FROM allocated",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(kind)
    .bind(payload)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Publish the final event and seal exactly one result in the parent's replay
/// slot in the same transaction that closes the private continuation.
pub async fn complete(
    pool: &PgPool,
    run: RunFence,
    node: Uuid,
    status: &Value,
    completion: &Value,
    result: &Value,
) -> ResultOf<AppendStep> {
    let mut tx = pool.begin().await?;
    let guard = match active(&mut tx, run, node).await? {
        Outcome::Applied(guard) => guard,
        other => return other.refusal(),
    };
    if guard.credit_blocked() {
        return Ok(Outcome::AllocationExceeded(Dimension::Credit));
    }
    let (credits,usd,duration):(i64,Option<String>,i64)=query_as(
        "SELECT coalesce(sum(c.measured_credit),0)::bigint,
            CASE WHEN count(o.cost_usd)=count(c.id) THEN coalesce(sum(o.cost_usd),0)::text END,
            greatest(0,extract(epoch FROM clock_timestamp()-s.created_at)*1000)::bigint
         FROM execution_delegate_step s LEFT JOIN execution_charge c
           ON (c.application_id,c.root_id,c.node_id)=(s.application_id,s.root_id,s.node_id) AND c.kind='model'
         LEFT JOIN operator_model_call o ON (o.application_id,o.id)=(c.application_id,c.operator_call_id)
         WHERE (s.application_id,s.root_id,s.node_id,s.position)=($1,$2,$3,0) GROUP BY s.created_at")
        .bind(guard.root.app).bind(guard.root.id).bind(node).fetch_one(&mut *tx).await?;
    let saved = append_locked(&mut tx, run, StepKind::ToolResult, result).await?;
    match saved {
        AppendStep::Committed => {}
        AppendStep::PayloadTooLarge => return Err(StoreError::LedgerInvariant),
        other => return Ok(Outcome::Applied(other)),
    }
    event(
        &mut tx,
        run,
        "subagent.finished",
        &json!({"toolCallId":node,"status":status,
            "durationMs":duration,"costCredits":credits,"costUsd":usd}),
    )
    .await?;
    event(&mut tx, run, "tool.completed", completion).await?;
    let outcome = guard
        .apply(
            &mut tx,
            Transition::Complete {
                fence: i64::from(run.fence),
            },
        )
        .await?;
    if outcome != Outcome::Applied(()) {
        return outcome.refusal();
    }
    tx.commit().await?;
    Ok(Outcome::Applied(saved))
}
