//! Read each projection from one snapshot, independently of event retention.
use std::collections::BTreeMap;

use patina_contracts::{
    ApplicationId,
    admin::{AdminExecutionPlan, AdminPlanRevision, AdminPlanStep, PlanChange},
    v1::{
        ChildAgent, ExecutionPlan, ExecutionPlans, PlanAttempt, PlanBalance, PlanDimension,
        PlanProgress, PlanRevision, PlanRevisionSummary, PlanRevisions, PlanStage, PlanSummary,
        PlanTarget, PlanTask,
    },
};
use patina_runtime::workflow::plan::Plan;
use sqlx::{PgPool, Postgres, Transaction, query, query_as, query_scalar, types::Json};
use uuid::Uuid;

use super::{Dimension, Root, StoreError};
use crate::{run::evidence::Access, session::sessions::ActorScope};

struct Read {
    tx: Transaction<'static, Postgres>,
    root: Root,
}

impl Read {
    async fn open(pool: &PgPool, access: Access<'_>, id: Uuid) -> Result<Option<Self>, StoreError> {
        let (app, tenant, actor) = match access {
            Access::Actor(s) => (s.application_id.0, Some(s.tenant_id), Some(s.actor_id)),
            Access::Operator(app) => (app.0, None, None),
        };
        let mut tx = pool.begin().await?;
        query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        let authorized = query(
            "SELECT FROM execution_root WHERE (application_id,id)=($1,$2)
            AND ($3::text IS NULL OR (tenant_id,actor_id)=($3,$4))",
        )
        .bind(app)
        .bind(id)
        .bind(tenant)
        .bind(actor)
        .fetch_optional(&mut *tx)
        .await?;
        Ok(authorized.map(|_| Self {
            tx,
            root: Root { app, id },
        }))
    }

    async fn heads(
        &mut self,
        id: Option<Uuid>,
        after: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<PlanSummary>, StoreError> {
        let rows=query_scalar::<_,Json<PlanSummary>>(
            "SELECT jsonb_build_object('rootId',p.root_id,'planId',p.id,'ownerNodeId',p.owner_node_id,
              'visibleRunId',question_owner(p.application_id,p.owner_run_id),
              'activeRevision',p.active_revision,'state',p.state,'createdAt',p.created_at,'closedAt',p.closed_at,
              'startedStages',(SELECT count(*) FROM execution_plan_stage s WHERE
                  (s.application_id,s.root_id,s.plan_id)=($1,$2,p.id)),
              'abandonedStages',ARRAY(SELECT stage->>'id' FROM jsonb_array_elements(v.definition->'stages') WITH ORDINALITY d(stage,pos)
                   WHERE p.state='closed' AND NOT EXISTS (SELECT FROM execution_plan_stage s
                      WHERE (s.application_id,s.root_id,s.plan_id,s.stage_id)=($1,$2,p.id,stage->>'id')) ORDER BY pos))
             FROM execution_plan p JOIN execution_plan_revision v
               ON (v.application_id,v.root_id,v.plan_id,v.revision)=($1,$2,p.id,p.active_revision)
             WHERE (p.application_id,p.root_id)=($1,$2) AND ($3::uuid IS NULL OR p.id=$3)
               AND ($4::uuid IS NULL OR p.id>$4) ORDER BY p.id LIMIT $5")
            .bind(self.root.app).bind(self.root.id).bind(id).bind(after).bind(limit)
            .fetch_all(&mut *self.tx).await?;
        Ok(rows.into_iter().map(|r| r.0).collect())
    }

    async fn history(
        &mut self,
        id: Uuid,
        after: i64,
        limit: i64,
        body: bool,
    ) -> Result<Vec<(Json<PlanRevisionSummary>, Option<Json<Plan>>)>, StoreError> {
        Ok(query_as(
            "SELECT jsonb_build_object('planId',v.plan_id,'revision',v.revision,'baseRevision',v.base_revision,
                'formatVersion',v.format_version,'digest',v.digest,'snapshotId',v.snapshot_id,
                'snapshotDigest',s.digest,'createdAt',v.created_at),CASE WHEN $6 THEN v.definition END
             FROM execution_plan_revision v LEFT JOIN execution_snapshot s ON (s.application_id,s.id)=($1,v.snapshot_id)
             WHERE (v.application_id,v.root_id,v.plan_id)=($1,$2,$3) AND v.revision>$4
             ORDER BY v.revision LIMIT $5")
            .bind(self.root.app).bind(self.root.id).bind(id).bind(after).bind(limit).bind(body)
            .fetch_all(&mut *self.tx).await?)
    }

    async fn revision(
        &mut self,
        head: &PlanSummary,
        number: i64,
    ) -> Result<PlanRevision, StoreError> {
        let Some((Json(summary), Some(Json(plan)))) =
            self.history(head.plan_id, number - 1, 1, true).await?.pop()
        else {
            return Err(StoreError::LedgerInvariant);
        };
        let Json(agents) = query_scalar::<_, Json<Vec<ChildAgent>>>(
            "SELECT coalesce(s.agent_body#>'{tools,children}','[]'::jsonb)
             FROM run r JOIN session s ON (s.application_id,s.id)=($1,r.session_id)
             WHERE (r.application_id,r.execution_root_id,r.id)=($1,$2,$3)",
        )
        .bind(self.root.app)
        .bind(self.root.id)
        .bind(head.owner_node_id)
        .fetch_one(&mut *self.tx)
        .await?;
        let stages = plan
            .stages
            .into_iter()
            .map(|s| PlanStage {
                id: s.id,
                tasks: s
                    .tasks
                    .into_iter()
                    .map(|t| PlanTask {
                        target: agents
                            .iter()
                            .find(|a| a.name == t.agent)
                            .map(|a| PlanTarget {
                                id: a.id,
                                version: a.version,
                            }),
                        id: t.id,
                        agent: t.agent,
                        task: t.task,
                    })
                    .collect(),
            })
            .collect();
        Ok(PlanRevision { summary, stages })
    }

    async fn progress(&mut self, head: &PlanSummary) -> Result<PlanProgress, StoreError> {
        let root = self.root;
        let lineage=query_scalar::<_,Uuid>(
            "WITH RECURSIVE path AS (
                SELECT id,parent_id,depth FROM execution_node WHERE (application_id,root_id,id)=($1,$2,$3)
                UNION ALL SELECT n.id,n.parent_id,n.depth FROM path p JOIN execution_node n
                    ON (n.application_id,n.root_id,n.id)=($1,$2,p.parent_id)
             ) SELECT id FROM path ORDER BY depth DESC")
            .bind(root.app).bind(root.id).bind(head.owner_node_id).fetch_all(&mut *self.tx).await?;
        let attempts = query_scalar::<_, Json<PlanAttempt>>(include_str!("attempts.sql"))
            .bind(root.app)
            .bind(root.id)
            .bind(head.plan_id)
            .fetch_all(&mut *self.tx)
            .await?
            .into_iter()
            .map(|a| a.0)
            .collect();
        let mut capacity = Vec::new();
        for c in root.capacity_for_ids(&mut self.tx, &lineage, None).await? {
            let dimension = match c.dimension {
                Dimension::Children => PlanDimension::Children,
                Dimension::Descendants => PlanDimension::Descendants,
                _ => continue,
            };
            capacity.push(PlanBalance {
                dimension,
                node_id: c.node_id,
                ceiling: c.ceiling,
                consumed: c.consumed,
                reserved: c.reserved,
                available: c.available,
            });
        }
        let (ceiling,reserved_model_calls)=query_as::<_,(i64,i64)>(
            "SELECT amendment_limit::bigint,plan_model_reserved($1,$2) FROM execution_plan WHERE (application_id,root_id,id)=($1,$2,$3)")
            .bind(root.app).bind(root.id).bind(head.plan_id).fetch_one(&mut *self.tx).await?;
        let consumed = head.active_revision - 1;
        capacity.push(PlanBalance {
            dimension: PlanDimension::Amendments,
            node_id: head.owner_node_id,
            ceiling,
            consumed,
            reserved: 0,
            available: ceiling - consumed,
        });
        for (kind, ceiling, consumed, free) in query_as::<_, (Dimension, i64, i64, i64)>(
            "SELECT dimension::text,ceiling,consumed,free FROM execution_allocation
             WHERE (application_id,root_id,node_id)=($1,$2,$2) AND mode='finite'
               AND dimension IN ('model_attempts','model_turns') ORDER BY dimension",
        )
        .bind(root.app)
        .bind(root.id)
        .fetch_all(&mut *self.tx)
        .await?
        {
            let dimension = if kind == Dimension::ModelTurns {
                PlanDimension::ModelTurns
            } else {
                PlanDimension::ModelAttempts
            };
            capacity.push(PlanBalance {
                dimension,
                node_id: root.id,
                ceiling,
                consumed,
                reserved: reserved_model_calls,
                available: free - reserved_model_calls,
            });
        }
        Ok(PlanProgress {
            lineage,
            attempts,
            capacity,
            reserved_model_calls,
        })
    }
}

pub async fn list(
    pool: &PgPool,
    access: Access<'_>,
    root: Uuid,
    after: Option<Uuid>,
    limit: u8,
) -> Result<Option<ExecutionPlans>, StoreError> {
    let Some(mut read) = Read::open(pool, access, root).await? else {
        return Ok(None);
    };
    let mut plans = read.heads(None, after, i64::from(limit) + 1).await?;
    let next_after = if plans.len() > usize::from(limit) {
        plans.pop();
        plans.last().map(|p| p.plan_id)
    } else {
        None
    };
    Ok(Some(ExecutionPlans { plans, next_after }))
}

async fn selected(
    pool: &PgPool,
    access: Access<'_>,
    root: Uuid,
    id: Uuid,
) -> Result<Option<(Read, PlanSummary)>, StoreError> {
    let Some(mut read) = Read::open(pool, access, root).await? else {
        return Ok(None);
    };
    Ok(read
        .heads(Some(id), None, 1)
        .await?
        .pop()
        .map(|head| (read, head)))
}

pub async fn detail(
    pool: &PgPool,
    scope: ActorScope<'_>,
    root: Uuid,
    id: Uuid,
) -> Result<Option<ExecutionPlan>, StoreError> {
    let Some((mut read, summary)) = selected(pool, Access::Actor(scope), root, id).await? else {
        return Ok(None);
    };
    let revision = read.revision(&summary, summary.active_revision).await?;
    let progress = read.progress(&summary).await?;
    Ok(Some(ExecutionPlan {
        summary,
        revision,
        progress,
    }))
}

pub async fn revisions(
    pool: &PgPool,
    scope: ActorScope<'_>,
    root: Uuid,
    id: Uuid,
    after: i64,
    limit: u8,
) -> Result<Option<PlanRevisions>, StoreError> {
    let Some((mut read, _)) = selected(pool, Access::Actor(scope), root, id).await? else {
        return Ok(None);
    };
    let mut revisions: Vec<_> = read
        .history(id, after, i64::from(limit) + 1, false)
        .await?
        .into_iter()
        .map(|(r, _)| r.0)
        .collect();
    let next_after = if revisions.len() > usize::from(limit) {
        revisions.pop();
        revisions.last().map(|r| r.revision)
    } else {
        None
    };
    Ok(Some(PlanRevisions {
        revisions,
        next_after,
    }))
}

pub async fn revision(
    pool: &PgPool,
    scope: ActorScope<'_>,
    root: Uuid,
    id: Uuid,
    number: i64,
) -> Result<Option<PlanRevision>, StoreError> {
    let Some((mut read, head)) = selected(pool, Access::Actor(scope), root, id).await? else {
        return Ok(None);
    };
    if !(1..=head.active_revision).contains(&number) {
        return Ok(None);
    }
    Ok(Some(read.revision(&head, number).await?))
}

pub async fn operator(
    pool: &PgPool,
    app: ApplicationId,
    root: Uuid,
    id: Uuid,
) -> Result<Option<AdminExecutionPlan>, StoreError> {
    let Some((mut read, summary)) = selected(pool, Access::Operator(app), root, id).await? else {
        return Ok(None);
    };
    let progress = read.progress(&summary).await?;
    let mut history = Vec::new();
    let mut previous = BTreeMap::new();
    for (Json(meta), definition) in read.history(id, 0, summary.active_revision, true).await? {
        let mut steps = Vec::new();
        let mut current = BTreeMap::new();
        for (i, s) in definition
            .ok_or(StoreError::LedgerInvariant)?
            .0
            .stages
            .into_iter()
            .enumerate()
        {
            for (j, t) in s.tasks.into_iter().enumerate() {
                let step_id = t.id.clone();
                let agent = t.agent.clone();
                let value = (i, j, s.id.clone(), t);
                let prior = previous.remove(&step_id);
                let change = if progress
                    .attempts
                    .iter()
                    .any(|a| a.step_id == step_id && a.started_revision < meta.revision)
                {
                    PlanChange::Frozen
                } else {
                    match prior {
                        None => PlanChange::Added,
                        Some(v) if v == value => PlanChange::Unchanged,
                        Some(_) => PlanChange::Changed,
                    }
                };
                current.insert(step_id.clone(), value);
                steps.push(AdminPlanStep {
                    step_id,
                    stage_id: s.id.clone(),
                    agent,
                    change,
                });
            }
        }
        history.push(AdminPlanRevision {
            summary: meta,
            steps,
            removed: previous.into_keys().collect(),
        });
        previous = current;
    }
    Ok(Some(AdminExecutionPlan {
        summary,
        progress,
        history,
    }))
}
