use super::{CounterCapacity, Dimension, Root, StoreError};
use crate::{execution::RunFence, sessions::ActorScope};
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId,
    v1::{
        CounterMode, ExecutionResources, Exhaustion, FundingMode, ResourceAllocation,
        ResourceCredit, ResourceDimension, ResourceLimits, ResourceScope, ResourceSnapshot,
        ResourceTime, ResourceWork,
    },
};
use sqlx::{FromRow, PgPool, query_as};
use uuid::Uuid;

pub enum Reader<'a> {
    Actor(ActorScope<'a>),
    Operator(ApplicationId),
    Worker(RunFence),
}

#[derive(FromRow)]
struct View {
    root_limit: Option<sqlx::types::Json<patina_contracts::v1::LimitReason>>,
    revision: i64,
    admitted_at: DateTime<Utc>,
    ended: Option<DateTime<Utc>>,
    reason: Option<String>,
    funding_kind: String,
    granted: i64,
    consumed: i64,
    outstanding_overshoot: Option<i64>,
    pending: i64,
    returned: i64,
    free: i64,
    allocated_below: i64,
    local: i64,
    attempts: Option<i32>,
    turns: Option<i32>,
    attempts_left: Option<i64>,
    turns_left: Option<i64>,
    attempts_spent: Option<i64>,
    turns_spent: Option<i64>,
    max_output_tokens: Option<i32>,
    enforced: Option<bool>,
    context_left: Option<i64>,
    attempt_mode: Option<String>,
    turn_mode: Option<String>,
    queue_expiry: Option<DateTime<Utc>>,
    wait_kind: Option<String>,
}

pub async fn resource_snapshot(
    pool: &PgPool,
    reader: Reader<'_>,
    id: Uuid,
    node: Option<Uuid>,
    after: Option<Uuid>,
) -> Result<Option<ExecutionResources>, StoreError> {
    Ok(read(pool, reader, id, node, after, false)
        .await?
        .map(|s| s.view))
}

/// Extra capacity for worker decisions stays outside the wire snapshot.
#[derive(Debug)]
pub struct FencedResources {
    pub view: ExecutionResources,
    pub capacity: Option<PlanCapacity>,
    pub workflow: Option<crate::workflows::WorkflowCapacity>,
}

#[derive(Debug)]
pub struct PlanCapacity {
    pub counters: Vec<CounterCapacity>,
    pub reserved_depth: i32,
    pub max_queued_width: i16,
    /// Paired attempts and turns across the entire root, including conversions.
    pub reserved_model_calls: i64,
    pub reserved_for_node: i64,
    pub amendments_remaining: Option<i64>,
    pub revision: i64,
    pub started_stages: i64,
    pub reserved_children: i64,
    pub reserved_stages: i64,
}

/// Remaining work in this view is net of all holds. The node can also
/// authorize calls against its own converted reservations.
pub async fn fenced_resource_snapshot(
    pool: &PgPool,
    run: RunFence,
) -> Result<Option<FencedResources>, StoreError> {
    read(pool, Reader::Worker(run), run.run_id.0, None, None, true).await
}

async fn read(
    pool: &PgPool,
    reader: Reader<'_>,
    id: Uuid,
    node: Option<Uuid>,
    after: Option<Uuid>,
    include_capacity: bool,
) -> Result<Option<FencedResources>, StoreError> {
    let (app, tenant, actor, fence) = match reader {
        Reader::Actor(s) => (s.application_id, Some(s.tenant_id), Some(s.actor_id), None),
        Reader::Operator(app) => (app, None, None, None),
        Reader::Worker(run) if id == run.run_id.0 && node.unwrap_or(id) == id => {
            (run.application_id, None, None, Some(run.fence))
        }
        Reader::Worker(_) => return Ok(None),
    };
    let node = node.unwrap_or(id);
    let id = if node == id {
        sqlx::query_scalar("SELECT root_id FROM execution_node WHERE application_id=$1 AND id=$2 AND run_id=id AND delegation_id IS NULL").bind(app.0).bind(node).fetch_optional(pool).await?.unwrap_or(id)
    } else {
        id
    };
    let root = Root { app: app.0, id };
    let mut tx = pool.begin().await?;
    // Read balances only after any preceding writer has released the root.
    let exists = sqlx::query(
        "SELECT id FROM execution_root WHERE (application_id,id)=($1,$2) AND (kind='run' OR ledger_format=2)
         AND ($3::text IS NULL OR (tenant_id,actor_id)=($3,$4)) FOR SHARE",
    )
    .bind(app.0)
    .bind(id)
    .bind(tenant)
    .bind(actor)
    .fetch_optional(&mut *tx)
    .await?;
    if exists.is_none() {
        return Ok(None);
    }
    let Some(v) = query_as::<_, View>(include_str!("snapshot.sql"))
        .bind(app.0)
        .bind(id)
        .bind(node)
        .bind(tenant)
        .bind(actor)
        .bind(fence)
        .fetch_optional(&mut *tx)
        .await?
    else {
        return Ok(None);
    };
    let path = root.lineage(&mut tx, node).await?;
    let Some(current) = path.first() else {
        return Ok(None);
    };
    let clock = root.sample(&mut tx).await?;
    if fence.is_some() && clock.deadline(&path).is_none() {
        return Ok(None);
    }
    let allocations = query_as::<_, AllocationRow>(
        "SELECT n.id,a.granted,a.returned,a.pending,a.consumed,a.free
         FROM execution_node n
         JOIN execution_root e ON (e.application_id,e.id)=(n.application_id,n.root_id)
         JOIN execution_allocation a ON (a.application_id,a.root_id,a.node_id)=(n.application_id,n.root_id,n.id)
         JOIN run r ON (r.application_id,r.id,r.execution_node_id)=(n.application_id,n.run_id,n.id)
         JOIN session s ON (s.application_id,s.id,s.tenant_id,s.actor_id)=(r.application_id,r.session_id,e.tenant_id,e.actor_id)
         WHERE (n.application_id,n.root_id,n.parent_id)=($1,$2,$3) AND n.delegation_id IS NULL
           AND ($4::text IS NULL OR (e.tenant_id,e.actor_id)=($4,$5)) AND n.released_at IS NULL
           AND a.dimension='credit' AND ($6::uuid IS NULL OR n.id>$6)
         ORDER BY n.id LIMIT 101",
    )
    .bind(app.0)
    .bind(id)
    .bind(node)
    .bind(tenant)
    .bind(actor)
    .bind(after)
    .fetch_all(&mut *tx)
    .await?;
    let slots = root.slots(&mut tx, &path, None, clock.now).await?;
    let mut view = v.render(&clock, &path, current, root.id, allocations, slots);
    let capacity = if current.funding.shared {
        let net_of_reservations =
            include_capacity || (fence.is_none() && current.requires_planning == Some(true));
        root.work_capacity(&mut tx, &path, &mut view, net_of_reservations)
            .await?
    } else {
        None
    };
    // A standalone caller can have workflow pins without needing a nested
    // fleet. This is capacity only. The worker checks the actual catalog.
    let workflow = if include_capacity && let Some(plan) = &capacity {
        let work = &view.resources.work;
        Some(
            crate::workflows::calls::capacity(&mut tx, root.app, node, work, &plan.counters)
                .await?,
        )
    } else {
        None
    };
    tx.commit().await?;
    Ok(Some(FencedResources {
        view,
        capacity,
        workflow,
    }))
}

impl Root {
    async fn work_capacity(
        self,
        conn: &mut sqlx::PgConnection,
        path: &[super::Node],
        view: &mut ExecutionResources,
        include_capacity: bool,
    ) -> Result<Option<PlanCapacity>, StoreError> {
        view.counters = sqlx::query_scalar::<_,sqlx::types::Json<_>>(
            "SELECT jsonb_object_agg(dimension,jsonb_build_object('consumed',consumed,'ceiling',ceiling))
             FROM execution_counter WHERE (application_id,root_id,node_id)=($1,$2,$3)")
            .bind(self.app).bind(self.id).bind(path[0].id).fetch_one(&mut *conn).await?.0;
        if include_capacity {
            return Ok(Some(
                self.plan_capacity(conn, path, &mut view.resources.work)
                    .await?,
            ));
        }
        view.resources.work.remaining_children = view
            .counters
            .as_ref()
            .and_then(|c| c.get("children"))
            .map(|c| c.ceiling - c.consumed);
        view.resources.work.remaining_descendants = sqlx::query_scalar(
            "SELECT min(ceiling-consumed)::bigint FROM execution_counter
             WHERE (application_id,root_id,dimension)=($1,$2,'descendants') AND node_id=ANY($3)",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(path.iter().map(|n| n.id).collect::<Vec<_>>())
        .fetch_one(conn)
        .await?;
        Ok(None)
    }

    async fn plan_capacity(
        self,
        conn: &mut sqlx::PgConnection,
        path: &[super::Node],
        work: &mut ResourceWork,
    ) -> Result<PlanCapacity, StoreError> {
        let counters = self.capacity(conn, path, None).await?;
        let (max_queued_width, reserved_model_calls, reserved_for_node, amendments_remaining,
             revision,started_stages,reserved_children,reserved_stages) =
            query_as::<_, (i16,i64,i64,Option<i64>,i64,i64,i64,i64)>(
                "SELECT coalesce(max(r.tasks),0::smallint),plan_model_reserved($1,$2),
                  (SELECT count(*) FROM execution_plan_call WHERE (application_id,root_id,node_id)=($1,$2,$3)),
                  p.amendment_limit::bigint-(p.active_revision-1),coalesce(p.active_revision,0),
                  (SELECT count(*) FROM execution_plan_stage s WHERE (s.application_id,s.root_id,s.plan_id)=($1,$2,p.id)),
                  coalesce(sum(r.tasks),0),count(r.tasks)
                 FROM (SELECT 1) seed LEFT JOIN execution_plan p
                   ON (p.application_id,p.root_id,p.owner_node_id)=($1,$2,$3) AND p.state='open'
                 LEFT JOIN execution_plan_reservation r ON (r.application_id,r.root_id,r.plan_id)=($1,$2,p.id)
                 GROUP BY p.id,p.amendment_limit,p.active_revision",
            ).bind(self.app).bind(self.id).bind(path[0].id).fetch_one(conn).await?;
        let available = |dimension| {
            counters
                .iter()
                .filter(|c| c.dimension == dimension)
                .map(|c| c.available)
                .min()
        };
        work.remaining_children = available(Dimension::Children);
        work.remaining_descendants = available(Dimension::Descendants);
        for remaining in [
            &mut work.remaining_model_attempts,
            &mut work.remaining_model_turns,
        ]
        .into_iter()
        .flatten()
        {
            *remaining = remaining
                .checked_sub(reserved_model_calls)
                .filter(|n| *n >= 0)
                .ok_or(StoreError::LedgerInvariant)?;
        }
        Ok(PlanCapacity {
            counters,
            reserved_depth: i32::from(max_queued_width > 0),
            max_queued_width,
            reserved_model_calls,
            reserved_for_node,
            amendments_remaining,
            revision,
            started_stages,
            reserved_children,
            reserved_stages,
        })
    }
}

type AllocationRow = (Uuid, i64, i64, i64, i64, i64);

impl View {
    fn render(
        self,
        clock: &super::clock::Clock,
        path: &[super::Node],
        current: &super::Node,
        id: Uuid,
        mut allocations: Vec<AllocationRow>,
        (active, available): (i32, i32),
    ) -> ExecutionResources {
        let v = self;
        let node = current.id;
        let next_after = (allocations.len() > 100).then(|| allocations[99].0);
        allocations.truncate(100);
        let time = clock.view(path, v.ended);
        let limits = ResourceLimits {
            credit: Some(v.granted),
            execution_ms: Some(clock.execution_limit / 1000),
            wall_ms: Some((clock.wall - v.admitted_at).num_milliseconds()),
            human_wait_ms: clock.human_limit.map(|u| u / 1000),
            max_depth: Some(current.depth_ceiling),
            max_parallel: Some(active + available),
            max_model_attempts: v.attempts,
            max_model_turns: v.turns,
        };
        let exhaustion = v.exhaustion(&limits, &time);
        let mode = |mode: Option<String>| match mode.as_deref() {
            Some("finite") => CounterMode::Limited,
            Some("unmetered") => CounterMode::Unmetered,
            _ => CounterMode::Unknown,
        };
        ExecutionResources {
            root_limit: v.root_limit.map(|j| j.0),
            counters: None,
            execution_root_id: id,
            execution_node_id: node,
            effective_resource_limits: limits,
            exhaustion,
            resources: ResourceSnapshot {
                as_of: clock.now.to_rfc3339(),
                revision: v.revision,
                time,
                credit: ResourceCredit {
                    mode: if v.funding_kind == "tenant" {
                        FundingMode::Metered
                    } else {
                        FundingMode::ServiceFunded
                    },
                    root_reserved: v.granted,
                    root_consumed: v.consumed,
                    outstanding_overshoot: v.outstanding_overshoot,
                    root_pending: v.pending,
                    root_available: v.free + v.allocated_below,
                    local_available: v.local,
                    reserved_for_other_work: if node == id {
                        v.allocated_below
                    } else {
                        v.allocated_below.saturating_sub(v.local).max(0)
                    },
                    unallocated: v.free,
                    returned: v.returned,
                },
                work: ResourceWork {
                    depth: current.depth,
                    remaining_depth: current.depth_ceiling - current.depth,
                    model_attempts_mode: mode(v.attempt_mode),
                    model_turns_mode: mode(v.turn_mode),
                    remaining_model_attempts: v.attempts_left,
                    remaining_model_turns: v.turns_left,
                    remaining_children: None,
                    remaining_descendants: None,
                    active_slots: active,
                    available_parallel_slots: available,
                },
                max_output_tokens: v.max_output_tokens,
                provider_enforces_output_limit: v.enforced,
                estimated_context_remaining: v.context_left,
                queue_expires_at: v.queue_expiry.map(|t| t.to_rfc3339()),
                wait_reason: v.wait_kind,
            },
            outstanding_allocations: allocations
                .into_iter()
                .map(
                    |(node_id, granted, returned, pending, consumed, available)| {
                        ResourceAllocation {
                            node_id,
                            granted,
                            returned,
                            pending,
                            consumed,
                            available,
                        }
                    },
                )
                .collect(),
            next_after,
        }
    }

    fn exhaustion(&self, l: &ResourceLimits, time: &ResourceTime) -> Option<Exhaustion> {
        use ResourceDimension as D;
        let (dimension, limit, consumed, remaining) = match self.reason.as_deref()? {
            "wall" => (
                D::Wall,
                l.wall_ms?,
                l.wall_ms? - time.wall_remaining_ms,
                time.wall_remaining_ms,
            ),
            "execution" => (
                D::Execution,
                l.execution_ms?,
                l.execution_ms? - time.execution_remaining_ms,
                time.execution_remaining_ms,
            ),
            "human_wait" => (
                D::HumanWait,
                l.human_wait_ms?,
                l.human_wait_ms? - time.human_wait_remaining_ms?,
                time.human_wait_remaining_ms?,
            ),
            "credit" => (D::Credit, self.granted, self.consumed, self.free),
            "model_attempts" => (
                D::ModelAttempts,
                i64::from(self.attempts?),
                self.attempts_spent?,
                self.attempts_left?,
            ),
            "model_turns" => (
                D::ModelTurns,
                i64::from(self.turns?),
                self.turns_spent?,
                self.turns_left?,
            ),
            _ => return None,
        };
        Some(Exhaustion {
            dimension,
            scope: ResourceScope::Root,
            limit,
            consumed,
            remaining,
        })
    }
}

pub async fn charges(
    pool: &PgPool,
    app: ApplicationId,
    run: Uuid,
) -> Result<Vec<patina_contracts::admin::ProviderCharge>, StoreError> {
    let rows = sqlx::query_scalar::<_, sqlx::types::Json<patina_contracts::admin::ProviderCharge>>(
        "SELECT jsonb_build_object(
             'id',c.id,'createdAt',c.created_at,'state',c.state,'purpose',c.purpose,'estimated',c.estimated,
             'reserved',coalesce(a.reserved,0),'settled',coalesce(c.measured_credit,a.settled),'overshoot',c.observed_overshoot::text,
             'outstandingOvershoot',CASE WHEN c.measured_credit IS NOT NULL THEN (c.observed_overshoot-c.overshoot_paid)::text END)
         FROM execution_charge c LEFT JOIN execution_charge_amount a
           ON (a.application_id,a.root_id,a.charge_id)=(c.application_id,c.root_id,c.id) AND a.dimension='credit'
         WHERE (c.application_id,c.run_id)=($1,$2) AND c.kind='model'
         ORDER BY c.created_at DESC,c.id DESC",
    )
    .bind(app.0)
    .bind(run)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|row| row.0).collect())
}

pub async fn evidence(
    pool: &PgPool,
    app: ApplicationId,
    node: Uuid,
) -> Result<Option<patina_contracts::admin::AuthorityEvidence>, StoreError> {
    let row:Option<(i16,String,String,bool,Vec<Uuid>)>=query_as("WITH RECURSIVE path AS (
        SELECT root_id,id,parent_id,depth FROM execution_node WHERE application_id=$1 AND id=$2 AND run_id=id
        UNION ALL
        SELECT n.root_id,n.id,n.parent_id,n.depth FROM execution_node n JOIN path p ON (n.application_id,n.root_id,n.id)=($1,p.root_id,p.parent_id)
    ) SELECT format_version,model,model_source,coalesce(effective#>'{permissions,rights}' ? 'amend_own_plan',false),ARRAY(SELECT id FROM path WHERE id<>$2 ORDER BY depth DESC)
      FROM execution_authority WHERE application_id=$1 AND node_id=$2 AND root_id=(SELECT root_id FROM path WHERE id=$2)")
      .bind(app.0).bind(node).fetch_optional(pool).await?;
    Ok(row.map(
        |(format_version, model, model_source, amend_own_plan, ancestors)| {
            patina_contracts::admin::AuthorityEvidence {
                format_version,
                model,
                model_source,
                amend_own_plan,
                ancestors,
            }
        },
    ))
}
