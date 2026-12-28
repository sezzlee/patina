//! Only a live owner can advance a plan. A split receipt is the stage receipt.
use super::{current, lock_owner};
use crate::{
    StoreError,
    access::scope::ActorScope,
    ledger::{
        Guard, Outcome, ResultOf, Tx, finish,
        splits::{self, ReservedStage, SplitGroup, SplitTask},
    },
    run::fence::RunFence,
    session::sessions::AdmissionLock,
};
use patina_contracts::{RunStatus, v1::ChildAgent};
use patina_runtime::workflow::plan::{EffectivePlan, Plan, Position, Progress, Stage};
use sqlx::{Acquire as _, FromRow, PgConnection, query, query_as, query_scalar, types::Json};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

#[derive(Debug, FromRow)]
pub struct Attempt {
    pub stage_id: String,
    pub step_id: String,
    pub logical_work_id: Uuid,
    pub started_revision: i64,
    pub group_id: Uuid,
    pub group_key: String,
    pub ordinal: i16,
    pub child_node_id: Uuid,
    #[sqlx(json)]
    pub status: RunStatus,
    pub collected_by: Option<Uuid>,
    pub collection_generation: Option<Uuid>,
}

#[derive(Debug)]
pub struct Evaluation {
    pub plan_id: Uuid,
    pub revision: i64,
    pub plan: EffectivePlan,
    pub progress: Progress,
    pub attempts: Vec<Attempt>,
}

/// Inspect the active definition and the exact attempts backing its frozen prefix.
/// Joining uses the returned group key through the existing split wait protocol.
pub async fn evaluate(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
) -> ResultOf<Evaluation> {
    match load(tx, scope, owner, AdmissionLock::Shared, None).await? {
        Outcome::Applied((guard, view)) => {
            if !current(tx, &guard, owner).await? {
                return Ok(Outcome::FenceLost);
            }
            Ok(Outcome::Applied(view))
        }
        other => other.refusal(),
    }
}

async fn load(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    mode: AdmissionLock,
    children: Option<&str>,
) -> ResultOf<(Guard, Evaluation)> {
    if owner.application_id != scope.application_id {
        return Ok(Outcome::NotFound);
    }
    let Some(guard) = lock_owner(tx, scope, owner, mode, children).await? else {
        return Ok(Outcome::NotFound);
    };
    if !guard.owns_plan() {
        return Ok(Outcome::AuthorityExceeded);
    }
    if !current(tx, &guard, owner).await? {
        return Ok(Outcome::FenceLost);
    }
    let root = guard.root;
    let Some((plan_id, revision, closed, Json(definition))) = query_as::<_, (Uuid,i64,bool,Json<Plan>)>(
        "SELECT p.id,p.active_revision,p.state='closed',v.definition
         FROM execution_plan p JOIN execution_plan_revision v
           ON (v.application_id,v.root_id,v.plan_id,v.revision)=(p.application_id,p.root_id,p.id,p.active_revision)
         WHERE (p.application_id,p.root_id,p.owner_node_id)=($1,$2,$3) FOR NO KEY UPDATE OF p"
    ).bind(root.app).bind(root.id).bind(owner.run_id.0).fetch_optional(&mut **tx).await? else {
        return Ok(Outcome::NotFound);
    };
    if closed {
        return Ok(Outcome::Stopped);
    }
    let steps = query_as::<_, (String, bool)>(
        "SELECT step_id,started_revision IS NOT NULL FROM execution_plan_step
         WHERE (application_id,root_id,plan_id)=($1,$2,$3) AND NOT retired
         ORDER BY step_id FOR NO KEY UPDATE",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(plan_id)
    .fetch_all(&mut **tx)
    .await?;

    // Missing runs or links must fail closed, never make a queued task eligible again.
    let attempts = query_as::<_, Attempt>(
        "SELECT s.stage_id,t.step_id,t.logical_work_id,t.started_revision,s.group_id,
                g.group_key,c.ordinal,c.child_node_id,c.collected_by::uuid AS collected_by,
                w.wait_generation AS collection_generation,
                to_jsonb(CASE WHEN r.status='waiting_mcp_task' THEN 'waiting' ELSE r.status::text END) AS status
         FROM execution_plan_attempt a
         JOIN execution_plan_stage s ON (s.application_id,s.root_id,s.plan_id,s.group_id)=
              (a.application_id,a.root_id,a.plan_id,a.group_id)
         JOIN execution_plan_step t ON (t.application_id,t.root_id,t.plan_id,t.step_id,t.started_revision)=
              (a.application_id,a.root_id,a.plan_id,a.step_id,s.revision)
         JOIN execution_split g ON (g.application_id,g.root_id,g.id)=(s.application_id,s.root_id,s.group_id)
         JOIN execution_split_child c ON (c.application_id,c.root_id,c.group_id,c.ordinal)=
              (a.application_id,a.root_id,a.group_id,a.ordinal)
         JOIN run r ON (r.application_id,r.execution_root_id,r.execution_parent_run_id,r.id)=
              (g.application_id,g.root_id,g.parent_run_id,c.child_node_id)
         LEFT JOIN workflow_call w ON (w.application_id,w.execution_root_id,w.parent_run_id,w.split_group_id,w.tool_call_id)=
              (g.application_id,g.root_id,g.parent_run_id,g.id,c.collected_by::uuid)
              AND c.child_node_id=ANY(w.split_tasks) AND w.sealed_outcome IS NOT NULL
         WHERE (a.application_id,a.root_id,a.plan_id,g.parent_run_id)=($1,$2,$3,$4)
         ORDER BY s.stage_id,c.ordinal"
    ).bind(root.app).bind(root.id).bind(plan_id).bind(owner.run_id.0).fetch_all(&mut **tx).await?;
    let states: BTreeMap<_, _> = attempts
        .iter()
        .map(|a| (a.step_id.clone(), a.status))
        .collect();
    if steps
        .iter()
        .any(|(id, started)| *started != states.contains_key(id))
    {
        return Err(StoreError::LedgerInvariant);
    }
    let mut plan = definition
        .validate(&BTreeSet::new())
        .map_err(|_| StoreError::LedgerInvariant)?;
    let progress = plan
        .reconcile(&states)
        .map_err(|_| StoreError::LedgerInvariant)?;
    check_reservations(tx, &guard, plan_id, plan.remaining()).await?;
    Ok(Outcome::Applied((
        guard,
        Evaluation {
            plan_id,
            revision,
            plan,
            progress,
            attempts,
        },
    )))
}

async fn check_reservations(
    conn: &mut PgConnection,
    guard: &Guard,
    plan_id: Uuid,
    remaining: &[Stage],
) -> Result<(), StoreError> {
    let root = guard.root;
    let lineage: Vec<_> = guard.path.iter().map(|node| node.id).collect();
    let held = query_as::<_, (String, i16, bool)>(
        "SELECT stage_id,tasks,lineage=$4 FROM execution_plan_reservation
         WHERE (application_id,root_id,plan_id)=($1,$2,$3) ORDER BY ordinal",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(plan_id)
    .bind(lineage)
    .fetch_all(conn)
    .await?;
    if held.len() != remaining.len()
        || held
            .iter()
            .zip(remaining)
            .any(|((id, width, same_path), stage)| {
                !same_path
                    || *id != stage.id
                    || usize::try_from(*width).ok() != Some(stage.tasks.len())
            })
    {
        return Err(StoreError::LedgerInvariant);
    }
    Ok(())
}

/// The supplied stage name is a precondition. All work and destinations come
/// from the locked plan and the owner's named catalog versions.
pub async fn start(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    base_revision: i64,
    stage_id: &str,
) -> ResultOf<SplitGroup> {
    let mut save = tx.begin().await?;
    let result = admit(&mut save, scope, owner, base_revision, stage_id).await;
    match finish(save, result).await {
        Err(StoreError::Query(sqlx::Error::Database(error)))
            if error.constraint() == Some("execution_split_fleet_ready") =>
        {
            Ok(Outcome::Unavailable)
        }
        other => other,
    }
}

async fn admit(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    base_revision: i64,
    stage_id: &str,
) -> ResultOf<SplitGroup> {
    let (guard, view) = match load(tx, scope, owner, AdmissionLock::Exclusive, None).await? {
        Outcome::Applied(pair) => pair,
        other => return other.refusal(),
    };
    let root = guard.root;
    let Some(stage) = view
        .plan
        .definition()
        .stages
        .iter()
        .find(|s| s.id == stage_id)
    else {
        return Ok(Outcome::Conflict);
    };
    if let Some(prior) = view.attempts.iter().find(|a| a.stage_id == stage_id) {
        if base_revision != prior.started_revision && base_revision != view.revision {
            return Ok(Outcome::Conflict);
        }
        let group = splits::load_group(
            tx,
            root,
            prior.group_id,
            &prior.group_key,
            stage.tasks.len(),
        )
        .await?;
        if !current(tx, &guard, owner).await? {
            return Ok(Outcome::FenceLost);
        }
        return Ok(Outcome::Replayed(group));
    }
    if view.revision != base_revision {
        return Ok(Outcome::Conflict);
    }
    match &view.progress.position {
        Position::Waiting(_) => return Ok(Outcome::Busy),
        Position::NeedsAttention(_) => return Ok(Outcome::Stopped),
        Position::Ready(next) if next == stage_id => (),
        _ => return Ok(Outcome::Conflict),
    }

    let Json(agents) = query_scalar::<_, Json<Vec<ChildAgent>>>(
        "SELECT coalesce(s.agent_body#>'{tools,children}','[]'::jsonb) FROM session s JOIN run r
         ON (r.application_id,r.session_id)=(s.application_id,s.id)
         WHERE (r.application_id,r.execution_root_id,r.id)=($1,$2,$3)",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(owner.run_id.0)
    .fetch_one(&mut **tx)
    .await?;
    let Some(targets) = stage
        .tasks
        .iter()
        .map(|task| {
            agents
                .iter()
                .find(|a| a.name == task.agent)
                .map(ChildAgent::selector)
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(Outcome::AuthorityExceeded);
    };
    let tasks: Vec<_> = stage
        .tasks
        .iter()
        .zip(&targets)
        .map(|(t, selector)| SplitTask {
            agent: &t.agent,
            selector,
            input: &t.task,
        })
        .collect();

    let reserved = ReservedStage {
        plan_id: view.plan_id,
        revision: view.revision,
        stage_id,
    };
    let key = reserved.convert(tx, &guard, stage).await?;
    let group =
        match splits::admit_group(tx, scope, &guard, owner, &key, &tasks, Some(&reserved)).await? {
            Outcome::Applied(group) => group,
            Outcome::Replayed(_) => return Ok(Outcome::Conflict),
            other => return other.refusal(),
        };
    reserved.record(tx, &guard, stage, &group).await?;
    if !current(tx, &guard, owner).await? {
        return Ok(Outcome::FenceLost);
    }
    Ok(Outcome::Applied(group))
}

impl ReservedStage<'_> {
    async fn convert(
        &self,
        conn: &mut PgConnection,
        guard: &Guard,
        stage: &Stage,
    ) -> Result<String, StoreError> {
        let root = guard.root;
        let tasks: Vec<_> = stage.tasks.iter().map(|t| &t.id).collect();
        let updated = query(
            "UPDATE execution_plan_step SET started_revision=$5
             WHERE (application_id,root_id,plan_id)=($1,$2,$3) AND step_id=ANY($4)
               AND kind='task' AND NOT retired AND started_revision IS NULL",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(self.plan_id)
        .bind(&tasks)
        .bind(self.revision)
        .execute(&mut *conn)
        .await?;
        if updated.rows_affected() != tasks.len() as u64 {
            return Err(StoreError::LedgerInvariant);
        }
        // Release precisely this stage's hold before the normal batch debit.
        // All remaining stages and every other owner's holds still count.
        let logical = query_scalar::<_, Uuid>(
            "DELETE FROM execution_plan_reservation r USING execution_plan_step s
             WHERE (r.application_id,r.root_id,r.plan_id,r.stage_id,r.lineage[1])=($1,$2,$3,$4,$5)
               AND r.tasks=$6 AND r.ordinal=(SELECT min(ordinal) FROM execution_plan_reservation
                   WHERE (application_id,root_id,plan_id)=($1,$2,$3))
               AND (s.application_id,s.root_id,s.plan_id,s.step_id)=(r.application_id,r.root_id,r.plan_id,r.stage_id)
               AND s.kind='stage' AND NOT s.retired RETURNING s.logical_work_id"
        ).bind(root.app).bind(root.id).bind(self.plan_id).bind(self.stage_id).bind(guard.node().id)
            .bind(i16::try_from(tasks.len()).map_err(|_| StoreError::LedgerInvariant)?)
            .fetch_optional(conn).await?.ok_or(StoreError::LedgerInvariant)?;
        Ok(format!("plan_{}", logical.simple()))
    }

    async fn record(
        &self,
        conn: &mut PgConnection,
        guard: &Guard,
        stage: &Stage,
        group: &SplitGroup,
    ) -> Result<(), StoreError> {
        let root = guard.root;
        query("INSERT INTO execution_plan_stage(application_id,root_id,plan_id,stage_id,revision,group_id)
               VALUES ($1,$2,$3,$4,$5,$6)")
            .bind(root.app).bind(root.id).bind(self.plan_id).bind(self.stage_id).bind(self.revision)
            .bind(group.id).execute(&mut *conn).await?;
        let tasks: Vec<_> = stage.tasks.iter().map(|t| &t.id).collect();
        query("INSERT INTO execution_plan_attempt(application_id,root_id,plan_id,step_id,group_id,ordinal)
               SELECT $1,$2,$3,step,$4,pos-1 FROM unnest($5::text[]) WITH ORDINALITY t(step,pos)")
            .bind(root.app).bind(root.id).bind(self.plan_id).bind(group.id).bind(tasks)
            .execute(&mut *conn).await?;
        let lineage: Vec<_> = guard.path.iter().map(|n| n.id).collect();
        let children: Vec<_> = group.children.iter().map(|c| c.node_id).collect();
        query("INSERT INTO execution_plan_call(application_id,root_id,node_id,plan_id,stage_id,lineage)
               SELECT $1,$2,id,$3,$4,array_prepend(id,$5::uuid[]) FROM unnest($6::uuid[]) c(id)
               UNION ALL SELECT $1,$2,($5::uuid[])[1],$3,$4,$5")
            .bind(root.app).bind(root.id).bind(self.plan_id).bind(self.stage_id)
            .bind(lineage).bind(children).execute(conn).await?;
        Ok(())
    }
}

/// Cancel the admitted group under the owner's fence. An unstarted stage can
/// only be removed by an amendment. Cancellation never thaws a queued task.
pub async fn cancel_stage(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    stage_id: &str,
) -> ResultOf<()> {
    let mut save = tx.begin().await?;
    let result = stop(&mut save, scope, owner, stage_id).await;
    finish(save, result).await
}

async fn stop(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    owner: RunFence,
    stage_id: &str,
) -> ResultOf<()> {
    let (guard, view) = match load(tx, scope, owner, AdmissionLock::Shared, Some("task")).await? {
        Outcome::Applied(pair) => pair,
        other => return other.refusal(),
    };
    let mut changed = false;
    let mut found = false;
    for attempt in view.attempts.iter().filter(|a| a.stage_id == stage_id) {
        found = true;
        match crate::ledger::cancel(tx, scope, guard.root.id, attempt.child_node_id).await? {
            Outcome::Applied(()) => changed = true,
            Outcome::Replayed(()) => (),
            other => return other.refusal(),
        }
    }
    if !current(tx, &guard, owner).await? {
        return Ok(Outcome::FenceLost);
    }
    Ok(if changed {
        Outcome::Applied(())
    } else if found {
        Outcome::Replayed(())
    } else {
        Outcome::NotFound
    })
}
