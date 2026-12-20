//! The caller owns the outer transaction (including any checkpoint or park).
//! The application serializes admission across roots. Within a root we lock
//! lineage by node id, then the driver or run, then targets in key order.
use crate::{
    StoreError,
    execution::RunFence,
    sessions::{ActorScope, AdmissionLock, lock_application_for_admission},
};
use patina_contracts::{RunId, SessionId, WorkflowId, v1::AgentSelector};
use patina_runtime::{
    authority::{Authority, Choice, Permissions, Restrictions, Right, Subject},
    workflow::canonical_digest,
};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Acquire, PgConnection, query, query_scalar, types::Json};
use uuid::Uuid;

use super::{
    Amounts, Call, Dimension, Guard, Outcome, Reservation, ResultOf, Root, Tx, authority, finish,
};
mod agents;
mod workflows;

#[derive(Clone, Copy)]
pub enum SpawnParent {
    Run(RunFence),
    Workflow { id: WorkflowId, generation: i32 },
}

#[derive(Clone, Copy, Serialize)]
pub enum Work<'a> {
    /// Shares are part of the original format 1 receipt and transfer only.
    Agent {
        target: &'a AgentSelector,
        shares: &'a Amounts,
    },
    WorkflowCall {
        snapshot: Uuid,
        index: i32,
        digest: &'a str,
    },
    WorkflowAttempt {
        path: &'a str,
        attempt: i32,
    },
    Delegate,
    TeamAssignment(SessionId),
    TeamWake(SessionId),
}

/// Optional subtree ceilings. Depth is absolute, including this edge.
#[derive(Default, PartialEq, Serialize)]
pub struct SpawnLimits {
    pub depth: Option<i32>,
    pub parallel: Option<i32>,
    pub children: Option<u32>,
    pub descendants: Option<u32>,
    pub workflow_calls: Option<u32>,
    pub invocations: Option<u32>,
    pub invocation_attempts: Option<u32>,
    pub tasks: Option<u32>,
    pub messages: Option<u32>,
}

#[derive(Serialize)]
pub struct Spawn<'a> {
    pub key: &'a str,
    pub work: Work<'a>,
    /// For a workflow attempt this is the complete recorded invocation request.
    pub input: &'a Value,
    pub restrictions: &'a Restrictions,
    pub limits: SpawnLimits,
}

impl Work<'_> {
    fn kind(self) -> &'static str {
        match self {
            Self::Agent { .. } => "task",
            Self::WorkflowCall { .. } => "workflow",
            Self::WorkflowAttempt { .. } => "workflow_step",
            Self::Delegate => "delegate",
            Self::TeamAssignment(_) => "team_assignment",
            Self::TeamWake(_) => "team_wake",
        }
    }

    fn counters(self) -> &'static [Dimension] {
        use Dimension::{
            Descendants, InvocationAttempts, Invocations, Messages, Tasks, WorkflowCalls,
        };
        match self {
            Self::WorkflowCall { .. } => &[Descendants, WorkflowCalls],
            Self::WorkflowAttempt { attempt: 1, .. } => {
                &[Descendants, Invocations, InvocationAttempts]
            }
            Self::WorkflowAttempt { .. } => &[Descendants, InvocationAttempts],
            Self::TeamAssignment(_) => &[Descendants, Tasks],
            Self::TeamWake(_) => &[Descendants, Messages],
            Self::Agent { .. } | Self::Delegate => &[Descendants],
        }
    }
}

pub async fn spawn(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root: Uuid,
    parent: RunFence,
    call: &Call<'_>,
) -> ResultOf<RunId> {
    let request = Spawn {
        key: call.key,
        work: Work::Agent {
            target: call.target,
            shares: &call.shares,
        },
        input: call.input,
        restrictions: &call.restrictions,
        limits: SpawnLimits::default(),
    };
    match spawn_batch(tx, scope, root, SpawnParent::Run(parent), &[request]).await? {
        Outcome::Applied(ids) => Ok(Outcome::Applied(RunId(single(&ids)?))),
        Outcome::Replayed(ids) => Ok(Outcome::Replayed(RunId(single(&ids)?))),
        other => other.refusal(),
    }
}

fn single(ids: &[Uuid]) -> Result<Uuid, StoreError> {
    match ids {
        [id] => Ok(*id),
        _ => Err(StoreError::LedgerInvariant),
    }
}

/// Admit a nonempty batch under one fenced owner. Results are node ids in
/// request order. A retry must find every key with its original digest.
/// Refusals roll back the savepoint even if the caller commits its transaction.
pub async fn spawn_batch(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root: Uuid,
    parent: SpawnParent,
    requests: &[Spawn<'_>],
) -> ResultOf<Vec<Uuid>> {
    let mut save = tx.begin().await?;
    let result = admit(&mut save, scope, Root::new(scope, root), parent, requests).await;
    finish(save, result).await
}

struct Batch<'a> {
    guard: Guard,
    scope: ActorScope<'a>,
    parent: SpawnParent,
    reservation: Reservation,
}

async fn admit(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root: Root,
    parent: SpawnParent,
    requests: &[Spawn<'_>],
) -> ResultOf<Vec<Uuid>> {
    lock_application_for_admission(tx, scope.application_id, AdmissionLock::Exclusive).await?;
    let Some(reservation) = root.lock(tx, scope).await? else {
        return Ok(Outcome::NotFound);
    };
    let id = match parent {
        SpawnParent::Run(run) if run.application_id == scope.application_id => run.run_id.0,
        SpawnParent::Workflow { id, .. } => id.0,
        SpawnParent::Run(_) => return Ok(Outcome::NotFound),
    };
    if reservation.policy_version != crate::execution::AUTHORITY {
        return Ok(Outcome::NotFound);
    }
    let Some(guard) = Guard::new(tx, root, id).await? else {
        return Ok(Outcome::NotFound);
    };
    if requests.is_empty() || requests.iter().any(|r| r.key.is_empty()) {
        return Ok(Outcome::InvalidLimits);
    }
    let batch = Batch {
        guard,
        scope,
        parent,
        reservation,
    };
    let digests = match batch.digests(requests)? {
        Outcome::Applied(digests) => digests,
        other => return other.refusal(),
    };
    let keys: Vec<_> = requests
        .iter()
        .zip(&digests)
        .map(|(r, d)| (r.key, &d[..]))
        .collect();
    if let Some(receipt) = root.replay(tx, id, &keys).await? {
        return Ok(receipt);
    }
    if let Some(reason) = batch.check(tx).await? {
        return Ok(reason);
    }
    if batch.reservation.ledger_format == 2
        && let Some(reason) = batch.consume(tx, requests).await?
    {
        return Ok(reason);
    }
    batch.lock_team(tx, requests).await?;
    let mut order: Vec<_> = (0..requests.len()).collect();
    order.sort_unstable_by_key(|&i| requests[i].key);
    let mut ids = vec![Uuid::nil(); requests.len()];
    for i in order {
        let r = &requests[i];
        let result = Item {
            batch: &batch,
            request: r,
            digest: &digests[i],
        }
        .admit(tx)
        .await?;
        let Outcome::Applied(child) = result else {
            return result.refusal();
        };
        ids[i] = child;
    }
    if let Some(reason) = batch.check(tx).await? {
        return Ok(reason);
    }
    if batch.reservation.ledger_format == 2 {
        let clock = root.sample(tx).await?;
        if let SpawnParent::Workflow { id, .. } = parent {
            let mut events = Vec::with_capacity(ids.len());
            for (r, run) in requests.iter().zip(&ids) {
                let Work::WorkflowAttempt { path, attempt } = r.work else {
                    return Err(StoreError::LedgerInvariant);
                };
                events.push(patina_contracts::v1::WorkflowEventBody::InvocationStarted {
                    path: path.to_owned(),
                    attempt: serde_json::from_value(attempt.into())?,
                    run_id: RunId(*run),
                });
            }
            crate::workflows::append_events(tx, scope.application_id, id, &events, clock.now)
                .await?;
            // A workflow driver has no run lease. Once it hands off a batch,
            // its children determine whether the execution clock advances.
            query("UPDATE execution_node SET wait_kind='children'
                    WHERE (application_id,root_id,id)=($1,$2,$3) AND slot_state IS NULL AND wait_generation IS NULL")
                .bind(root.app).bind(root.id).bind(id.0).execute(&mut **tx).await?;
        }
        root.tick(tx, &clock, matches!(parent, SpawnParent::Workflow { .. }))
            .await?;
    }
    Ok(Outcome::Applied(ids))
}

impl Batch<'_> {
    fn digests(&self, requests: &[Spawn<'_>]) -> ResultOf<Vec<[u8; 32]>> {
        let root = self.guard.root;
        let id = self.guard.node().id;
        let mut digests = Vec::with_capacity(requests.len());
        for r in requests {
            let hash = if self.reservation.ledger_format == 1 {
                let Work::Agent { target, shares } = r.work else {
                    return Ok(Outcome::Unavailable);
                };
                if r.limits != SpawnLimits::default() {
                    return Ok(Outcome::InvalidLimits);
                }
                canonical_digest(
                    "patina/task/v1",
                    &(
                        root.app,
                        root.id,
                        id,
                        r.key,
                        target,
                        r.input,
                        r.restrictions,
                        shares,
                    ),
                )?
            } else {
                canonical_digest("patina/spawn/v2", &(root.app, root.id, id, r))?
            };
            digests.push(Sha256::digest(hash.as_bytes()).into());
        }

        Ok(Outcome::Applied(digests))
    }

    async fn check(
        &self,
        conn: &mut PgConnection,
    ) -> Result<Option<Outcome<Vec<Uuid>>>, StoreError> {
        let root = self.guard.root;
        let node = self.guard.node();
        let clock = root.sample(conn).await?;
        if self.reservation.stopped || clock.deadline(&self.guard.path).is_none() {
            return Ok(Some(Outcome::Stopped));
        }
        if self.guard.credit_blocked() {
            return Ok(Some(Outcome::AllocationExceeded(Dimension::Credit)));
        }
        if self.reservation.period_start.is_some()
            && query_scalar::<_, bool>(
                "SELECT revoked FROM credit_allocation WHERE (application_id,tenant_id)=($1,$2)
             ORDER BY revision DESC LIMIT 1 FOR SHARE",
            )
            .bind(root.app)
            .bind(self.scope.tenant_id)
            .fetch_one(&mut *conn)
            .await?
        {
            return Ok(Some(Outcome::AllowanceExhausted));
        }
        let current = match self.parent {
            SpawnParent::Run(run) => {
                if !authority::live(conn, root, &self.guard.path).await? {
                    return Ok(Some(Outcome::AuthorityExceeded));
                }
                node.owns(i64::from(run.fence),clock.now) && query(
                    "SELECT FROM run WHERE (application_id,execution_root_id,execution_node_id,id,fence)=($1,$2,$3,$3,$4)
                       AND status='running' AND lease_expires_at>clock_timestamp() AND cancel_requested_at IS NULL
                       AND (execution_deadline_at IS NULL OR execution_deadline_at>clock_timestamp()) FOR NO KEY UPDATE")
                    .bind(root.app).bind(root.id).bind(node.id).bind(run.fence).fetch_optional(conn).await?.is_some()
            }
            SpawnParent::Workflow { generation, .. } => {
                let Some((seq,live))=sqlx::query_as::<_,(i32,bool)>(
                    "SELECT last_event_seq,status='running' AND cancel_requested_at IS NULL
                        AND NOT workflow_cancel_pending(application_id,id)
                        AND workflow_deadline(deadline_at,paused_budget,clock_timestamp())>clock_timestamp()
                     FROM workflow WHERE (application_id,execution_root_id,execution_node_id,id)=($1,$2,$3,$3)
                        AND rust_owned FOR UPDATE")
                    .bind(root.app).bind(root.id).bind(node.id).fetch_optional(&mut *conn).await? else {return Ok(Some(Outcome::NotFound))};
                if !live {
                    return Ok(Some(Outcome::Stopped));
                }
                if !authority::live(conn, root, &self.guard.path).await? {
                    return Ok(Some(Outcome::AuthorityExceeded));
                }
                seq == generation
            }
        };
        Ok((!current).then_some(Outcome::FenceLost))
    }

    async fn consume(
        &self,
        conn: &mut PgConnection,
        requests: &[Spawn<'_>],
    ) -> Result<Option<Outcome<Vec<Uuid>>>, StoreError> {
        let mut totals = Amounts::new();
        for r in requests {
            for &d in r.work.counters().iter().chain([&Dimension::Children]) {
                let n = totals.entry(d).or_default();
                let Some(next) = n.checked_add(1) else {
                    return Ok(Some(Outcome::Overflow));
                };
                *n = next;
            }
        }
        let root = self.guard.root;
        let ids: Vec<_> = self.guard.path.iter().map(|n| n.id).collect();
        for (dimension, total) in totals {
            let nodes = if dimension == Dimension::Children {
                &ids[..1]
            } else {
                &ids[..]
            };
            let changed = query(
                "UPDATE execution_counter SET consumed=consumed+$5
                WHERE (application_id,root_id,dimension)=($1,$2,$3::text) AND node_id=ANY($4)
                  AND ceiling-consumed >= $5",
            )
            .bind(root.app)
            .bind(root.id)
            .bind(dimension)
            .bind(nodes)
            .bind(total)
            .execute(&mut *conn)
            .await?
            .rows_affected();
            if changed != nodes.len() as u64 {
                return Ok(Some(Outcome::AllocationExceeded(dimension)));
            }
            // The root defaults and the workflow's own pinned limit may differ.
            // Check the aggregate once, before opening any attempt sessions.
            if dimension == Dimension::Invocations
                && let SpawnParent::Workflow { id, .. } = self.parent
                && query_scalar::<_, bool>(
                    "SELECT c.consumed > w.max_invocations
                     FROM workflow w JOIN execution_counter c ON (c.application_id,c.root_id,c.node_id)
                        =(w.application_id,w.execution_root_id,w.execution_node_id)
                     WHERE (w.application_id,w.execution_root_id,w.id)=($1,$2,$3)
                       AND c.dimension='invocations'",
                )
                .bind(root.app)
                .bind(root.id)
                .bind(id.0)
                .fetch_one(&mut *conn)
                .await?
            {
                return Ok(Some(Outcome::AllocationExceeded(dimension)));
            }
        }
        Ok(None)
    }
}

struct Item<'a> {
    batch: &'a Batch<'a>,
    request: &'a Spawn<'a>,
    digest: &'a [u8],
}

#[derive(Default)]
struct NodeLimits {
    depth: Option<i32>,
    parallel: Option<i32>,
    invocations: Option<u32>,
    execution_us: Option<i64>,
    wall: Option<chrono::DateTime<chrono::Utc>>,
}

struct Attempt {
    logical: Uuid,
    number: i32,
    max: i32,
    ordinal: i32,
}

impl Item<'_> {
    async fn admit(&self, tx: &mut Tx<'_>) -> ResultOf<Uuid> {
        let r = self.request;
        let node = self.batch.guard.node();
        if node.depth >= node.depth_ceiling || r.limits.depth.is_some_and(|d| d <= node.depth) {
            return Ok(Outcome::DepthExceeded);
        }
        if r.limits.parallel.is_some_and(|p| p <= 0) {
            return Ok(Outcome::InvalidLimits);
        }
        match (self.batch.parent, r.work) {
            (
                SpawnParent::Run(run),
                Work::WorkflowCall {
                    snapshot,
                    index,
                    digest,
                },
            ) => self.workflow(tx, run, snapshot, index, digest).await,
            (SpawnParent::Workflow { id, .. }, Work::WorkflowAttempt { path, attempt }) => {
                self.attempt(tx, id, path, attempt).await
            }
            (SpawnParent::Run(_), Work::Delegate) => self.delegate(tx).await,
            (SpawnParent::Run(_), Work::TeamAssignment(s) | Work::TeamWake(s)) => {
                self.member(tx, s).await
            }
            (SpawnParent::Run(_), Work::Agent { target, .. }) => self.agent(tx, target).await,
            _ => Ok(Outcome::AuthorityExceeded),
        }
    }

    fn binding(&self) -> Result<&Authority, StoreError> {
        self.batch
            .guard
            .authority()
            .ok_or(StoreError::LedgerInvariant)
    }

    fn repeats(&self, subject: &Subject) -> bool {
        self.batch
            .guard
            .path
            .iter()
            .filter_map(|n| n.binding.as_ref())
            .any(|a| a.subject.repeats(subject))
    }

    async fn delegate(&self, tx: &mut Tx<'_>) -> ResultOf<Uuid> {
        let owner = self.binding()?;
        if self.repeats(&Subject::Delegate) {
            return Ok(Outcome::CallCycle);
        }
        if !owner.permissions.rights.contains(&Right::Delegate)
            || self
                .request
                .restrictions
                .model
                .as_ref()
                .is_some_and(|m| m != &owner.model)
        {
            return Ok(Outcome::AuthorityExceeded);
        }
        let mut candidate = owner.clone();
        candidate.subject = Subject::Delegate;
        candidate.choice = Choice::Parent;
        // The private dispatcher has no box, native search, write or coordination route.
        candidate.permissions = Permissions {
            rights: owner
                .permissions
                .rights
                .iter()
                .filter(|r| matches!(r, Right::Diagnose | Right::Gateway { write: false, .. }))
                .cloned()
                .collect(),
            ..Permissions::default()
        };
        candidate.destinations.clear();
        let Ok(child) = owner.child(
            candidate,
            &[owner.model.clone()].into(),
            &Permissions::default(),
            self.request.restrictions,
        ) else {
            return Ok(Outcome::AuthorityExceeded);
        };
        self.insert(tx, &child, &NodeLimits::default(), None).await
    }

    async fn insert(
        &self,
        tx: &mut Tx<'_>,
        child: &Authority,
        limits: &NodeLimits,
        attempt: Option<&Attempt>,
    ) -> ResultOf<Uuid> {
        let guard = &self.batch.guard;
        let root = guard.root;
        let r = self.request;
        let hash = child.digest()?;
        let node = guard.node();
        let depth = r.limits.depth.into_iter().chain(limits.depth).min();
        let parallel = r.limits.parallel.into_iter().chain(limits.parallel).min();
        if self.batch.reservation.ledger_format == 1 {
            let Work::Agent { shares, .. } = r.work else {
                return Ok(Outcome::Unavailable);
            };
            let legacy = super::Child {
                key: r.key,
                kind: super::ChildKind::Task,
                shares: shares.clone(),
                request_digest: self.digest,
                authority_digest: &hash,
                execution_us: limits.execution_us,
                wall_deadline_at: limits.wall,
                max_parallel: parallel,
            };
            let outcome = root
                .allocate_locked(
                    tx,
                    self.batch.scope,
                    &self.batch.reservation,
                    &guard.path,
                    &[legacy],
                    depth,
                )
                .await?;
            let Outcome::Applied(ids) = outcome else {
                return outcome.refusal();
            };
            let id = single(&ids)?;
            authority::bind(tx, root.app, root.id, id, child).await?;
            return Ok(Outcome::Applied(id));
        }
        let fence = match self.batch.parent {
            SpawnParent::Run(run) => run.fence,
            SpawnParent::Workflow { generation, .. } => generation,
        };
        let id = Uuid::now_v7();
        query("INSERT INTO execution_node(application_id,root_id,id,parent_id,kind,depth,admission_key,
                request_digest,state,depth_ceiling,parallel_ceiling,authority_digest,execution_limit_us,wall_deadline_at,
                run_id,workflow_id,delegation_id,logical_work_id,attempt_number,max_attempts,admission_fence,counter_limits)
             SELECT application_id,root_id,$4,id,$5,depth+1,$6,$7,'open',least(depth_ceiling,$8),least(parallel_ceiling,$9),
                $10,least(execution_limit_us,$11),least(wall_deadline_at,$12,(SELECT wall_deadline_at FROM execution_root WHERE (application_id,id)=($1,$2))),
                CASE $5 WHEN 'workflow' THEN NULL WHEN 'delegate' THEN run_id ELSE $4 END,
                CASE $5 WHEN 'workflow' THEN $4 WHEN 'workflow_step' THEN id END,
                CASE WHEN $5='delegate' THEN $4 END,$13,$14,$15,$16,$17
             FROM execution_node WHERE (application_id,root_id,id)=($1,$2,$3)")
            .bind(root.app).bind(root.id).bind(node.id).bind(id).bind(r.work.kind()).bind(r.key)
            .bind(self.digest).bind(depth).bind(parallel).bind(&hash[..]).bind(limits.execution_us).bind(limits.wall)
            .bind(attempt.map(|a|a.logical)).bind(attempt.map(|a|a.number)).bind(attempt.map(|a|a.max))
            .bind(fence).bind(Json(SpawnLimits {
                invocations: r.limits.invocations.into_iter().chain(limits.invocations).min(),
                ..r.limits
            })).execute(&mut **tx).await?;
        authority::bind(tx, root.app, root.id, id, child).await?;
        query("WITH charge AS (
            INSERT INTO execution_charge(application_id,root_id,id,node_id,kind,operation_key,request_digest,state,created_at,settled_at)
            VALUES ($1,$2,$3,$4,'child',$5,$6,'measured',statement_timestamp(),statement_timestamp()) RETURNING id
        ) INSERT INTO execution_charge_amount(application_id,root_id,charge_id,dimension,reserved,settled)
            SELECT $1,$2,id,d,1,1 FROM charge CROSS JOIN unnest($7::text[]) d")
            .bind(root.app).bind(root.id).bind(id).bind(node.id).bind(r.key).bind(self.digest)
            .bind(r.work.counters()).execute(&mut **tx).await?;
        Ok(Outcome::Applied(id))
    }
}

// An inbox-only send has a durable team_message receipt but no child node.
// The caller owns the root lock and rolls back the message on any refusal.
impl Guard {
    pub(crate) async fn charge_message(
        &self,
        conn: &mut PgConnection,
        run: RunFence,
        id: Uuid,
        digest: &[u8],
    ) -> Result<bool, StoreError> {
        let root = self.root;
        let nodes: Vec<_> = self.path.iter().map(|node| node.id).collect();
        let count=query("UPDATE execution_counter SET consumed=consumed+1
            WHERE (application_id,root_id,dimension)=($1,$2,'messages') AND node_id=ANY($3) AND consumed<ceiling")
            .bind(root.app).bind(root.id).bind(&nodes).execute(&mut *conn).await?.rows_affected();
        if count != nodes.len() as u64 || !self.permits(conn, run).await? {
            return Ok(false);
        }
        query("WITH charge AS (
            INSERT INTO execution_charge(application_id,root_id,id,node_id,kind,operation_key,request_digest,state,created_at,settled_at)
            VALUES ($1,$2,$3,$4,'message',$3::uuid::text,$5,'measured',statement_timestamp(),statement_timestamp()) RETURNING id
        ) INSERT INTO execution_charge_amount(application_id,root_id,charge_id,dimension,reserved,settled)
            SELECT $1,$2,id,'messages',1,1 FROM charge")
            .bind(root.app).bind(root.id).bind(id).bind(self.node().id).bind(digest).execute(&mut *conn).await?;
        root.advance(conn).await?;
        Ok(true)
    }
}
