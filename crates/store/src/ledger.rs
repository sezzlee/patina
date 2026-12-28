//! Execution limits, measured spend and resource reservations. Callers own the
//! READ COMMITTED transaction so operational records and resource counters commit together.
//!
//! Lock order for existing rows (skip unused steps) is application admission →
//! `execution_root` → `execution_node` lineage by ascending id → workflow/invocation →
//! parent run → other runs by id → plan head → plan steps by id → waits/groups →
//! root `team_turn` → other turns and members by id → `team_job` →
//! reservations, allocations, charges.

mod admission;
pub(crate) use admission::admit_workflow;
mod allocation;
pub(crate) mod authority;
mod capacity;
pub use capacity::CounterCapacity;
mod clock;
pub mod delegate;
mod lifecycle;
mod maintenance;
pub mod plans;
pub mod provider;
mod release;
mod runs;
pub(crate) mod workflow;
pub(crate) use runs::PoolState;
mod snapshot;
mod spawn;
pub mod splits;
pub use snapshot::{
    FencedResources, PlanCapacity, Reader, charges, evidence, fenced_resource_snapshot,
    resource_snapshot,
};
pub use spawn::{Spawn, SpawnLimits, SpawnParent, Work, spawn, spawn_batch};

pub use clock::Deadline;
pub(crate) use lifecycle::Guard;
pub use lifecycle::{Transition, Wait, deadline, transition};
pub(crate) use maintenance::maintain;
pub use maintenance::{cancel, drain, sweep};

use std::collections::BTreeMap;

use sqlx::{FromRow, PgConnection, Postgres, Transaction, query, query_as};
use uuid::Uuid;

use crate::{StoreError, session::sessions::ActorScope};

pub(crate) use admission::admit_root;
pub use admission::{
    Limits, RootAdmission, mark_nested_workflow_root, mark_workflow_user_catalog_root,
};
pub use allocation::Call;
pub use release::{Release, close_root, release_child};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, sqlx::Type, serde::Serialize)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum Dimension {
    Usd,
    ApplicationBudget,
    ModelAttempts,
    ModelTurns,
    WorkflowCalls,
    Invocations,
    InvocationAttempts,
    Tasks,
    Messages,
    Descendants,
    Children,
    Amendments,
}

impl Dimension {
    #[must_use]
    pub fn is_budget(self) -> bool {
        matches!(self, Self::Usd | Self::ApplicationBudget)
    }
}

pub type Amounts = BTreeMap<Dimension, i64>;

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome<T> {
    Applied(T),
    Replayed(T),
    NotFound,
    Unconfigured,
    UnpricedModel,
    Unavailable,
    FenceLost,
    InvalidLimits,
    Conflict,
    AllocationExceeded(Dimension),
    DepthExceeded,
    AuthorityExceeded,
    GatewayUnavailable,
    CallCycle,
    Stopped,
    Busy,
    Overflow,
}

impl<T> Outcome<T> {
    fn refusal<U>(self) -> ResultOf<U> {
        Ok(match self {
            Self::Applied(_) | Self::Replayed(_) => return Err(StoreError::LedgerInvariant),
            Self::NotFound => Outcome::NotFound,
            Self::Unconfigured => Outcome::Unconfigured,
            Self::UnpricedModel => Outcome::UnpricedModel,
            Self::Unavailable => Outcome::Unavailable,
            Self::FenceLost => Outcome::FenceLost,
            Self::InvalidLimits => Outcome::InvalidLimits,
            Self::Conflict => Outcome::Conflict,
            Self::AllocationExceeded(d) => Outcome::AllocationExceeded(d),
            Self::DepthExceeded => Outcome::DepthExceeded,
            Self::AuthorityExceeded => Outcome::AuthorityExceeded,
            Self::GatewayUnavailable => Outcome::GatewayUnavailable,
            Self::CallCycle => Outcome::CallCycle,
            Self::Stopped => Outcome::Stopped,
            Self::Busy => Outcome::Busy,
            Self::Overflow => Outcome::Overflow,
        })
    }
}

type Tx<'a> = Transaction<'a, Postgres>;
type ResultOf<T> = Result<Outcome<T>, StoreError>;

// A refusal can follow earlier transfers in the same batch. A caller may
// still commit its outer transaction, for example to park a funding waiter.
async fn finish<T>(tx: Tx<'_>, result: ResultOf<T>) -> ResultOf<T> {
    if matches!(result, Ok(Outcome::Applied(_))) {
        tx.commit().await?;
    } else {
        tx.rollback().await?;
        if let Err(StoreError::Query(sqlx::Error::Database(error))) = &result
            && error.constraint() == Some("planning_fleet_ready")
        {
            return Ok(Outcome::Unavailable);
        }
        if let Err(StoreError::Query(sqlx::Error::Database(error))) = &result
            && error.code().as_deref() == Some("22003")
        {
            return Ok(Outcome::Overflow);
        }
    }
    result
}

#[derive(Clone, Copy)]
struct Root {
    app: Uuid,
    id: Uuid,
}

#[derive(FromRow)]
struct Reservation {
    nested_workflow: bool,
    state: String,
    revision: i64,
    stopped: bool,
    clock_active: bool,
}

#[derive(FromRow)]
struct Funding {
    root_stopped: bool,
    spend_limit: Option<Dimension>,
}

#[derive(FromRow)]
struct Node {
    #[sqlx(flatten)]
    funding: Funding,
    requires_nested_workflow: Option<bool>,
    requires_planning: Option<bool>,
    binding: sqlx::types::Json<patina_runtime::authority::Authority>,
    id: Uuid,
    depth: i32,
    depth_ceiling: i32,
    authority_digest: Vec<u8>,
    run_id: Option<Uuid>,
    state: String,
    stopped: bool,
    released: bool,
    cancel_requested_at: Option<chrono::DateTime<chrono::Utc>>,
    slot_state: Option<String>,
    slot_fence: Option<i64>,
    slot_expires_at: Option<chrono::DateTime<chrono::Utc>>,
    wait_generation: Option<Uuid>,
    delegated: bool,
    split_group: Option<Uuid>,
    execution_limit_us: Option<i64>,
    execution_start_offset_us: Option<i64>,
    wall_deadline_at: Option<chrono::DateTime<chrono::Utc>>,
}

// Lineage is ordered leaf first. Format 2 has a single owner for both
// attempt and turn counters.
fn funding_path(path: &[Node]) -> &[Node] {
    &path[path.len() - 1..]
}

// A lead may finish while already admitted children are still executing.
fn blocked(path: &[Node]) -> bool {
    path.iter().enumerate().any(|(index, n)| {
        n.stopped
            && (index == 0
                || n.state != "completed"
                || n.released
                || n.cancel_requested_at.is_some())
    })
}

impl Root {
    fn new(scope: ActorScope<'_>, id: Uuid) -> Self {
        Self {
            app: scope.application_id.0,
            id,
        }
    }

    async fn lock(
        self,
        conn: &mut PgConnection,
        scope: ActorScope<'_>,
    ) -> Result<Option<Reservation>, StoreError> {
        Ok(query_as(
            "SELECT requires_nested_workflow IS TRUE AS nested_workflow,state,revision,
                    state <> 'open' OR cancel_requested_at IS NOT NULL OR stop_reason IS NOT NULL AS stopped,
                    running_since IS NOT NULL OR human_since IS NOT NULL AS clock_active
             FROM execution_root WHERE ledger_format=2 AND (application_id,id,tenant_id,actor_id)=($1,$2,$3,$4)
             FOR NO KEY UPDATE")
            .bind(self.app).bind(self.id).bind(scope.tenant_id).bind(scope.actor_id)
            .fetch_optional(conn).await?)
    }

    async fn lineage(self, conn: &mut PgConnection, node: Uuid) -> Result<Vec<Node>, StoreError> {
        self.lock_path(conn, node, None).await
    }

    async fn lock_path(
        self,
        conn: &mut PgConnection,
        node: Uuid,
        children: Option<&str>,
    ) -> Result<Vec<Node>, StoreError> {
        let mut nodes: Vec<Node> = query_as(
            "WITH RECURSIVE path AS (
                SELECT id,parent_id FROM execution_node WHERE (application_id,root_id,id)=($1,$2,$3)
                UNION ALL
                SELECT n.id,n.parent_id FROM execution_node n JOIN path p ON n.id=p.parent_id
                WHERE (n.application_id,n.root_id)=($1,$2)
             ), targets AS (
                SELECT id FROM path
                UNION ALL
                SELECT id FROM execution_node WHERE (application_id,root_id,parent_id)=($1,$2,$3)
                    AND kind=$4 AND released_at IS NULL
             ), locked AS MATERIALIZED (
                SELECT n.* FROM execution_node n JOIN targets USING(id)
                WHERE (n.application_id,n.root_id)=($1,$2)
                ORDER BY n.id FOR NO KEY UPDATE OF n
             )
             SELECT e.state<>'open' OR e.cancel_requested_at IS NOT NULL OR e.stop_reason IS NOT NULL AS root_stopped,
                    e.requires_nested_workflow,e.requires_planning,
                    (SELECT execution_spend_limit($1,$2)) AS spend_limit,
                    a.effective AS binding,n.id,n.depth,n.depth_ceiling,n.authority_digest,n.run_id,
                    n.state,n.state NOT IN ('open','running') OR n.cancel_requested_at IS NOT NULL
                        OR n.completed_at IS NOT NULL
                        OR n.released_at IS NOT NULL AS stopped,
                    n.released_at IS NOT NULL AS released,n.cancel_requested_at,
                    n.slot_state,n.slot_fence,n.slot_expires_at,n.wait_generation,
                    n.delegation_id IS NOT NULL AS delegated,
                    (SELECT x.group_id FROM execution_split_child x
                        WHERE (x.application_id,x.root_id,x.child_node_id)=($1,$2,n.id)) AS split_group,
                    n.execution_limit_us,n.execution_start_offset_us,n.wall_deadline_at
             FROM locked n JOIN path USING(id) JOIN execution_root e ON (e.application_id,e.id)=(n.application_id,n.root_id) LEFT JOIN execution_authority a ON (a.application_id,a.root_id,a.node_id)=(n.application_id,n.root_id,n.id)",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(node)
        .bind(children)
        .fetch_all(conn)
        .await?;
        nodes.sort_unstable_by_key(|n| std::cmp::Reverse(n.depth));
        for n in &nodes {
            if n.authority_digest != n.binding.digest()? {
                return Err(StoreError::LedgerInvariant);
            }
        }
        Ok(nodes)
    }

    async fn grant(
        self,
        conn: &mut PgConnection,
        node: Uuid,
        amounts: &Amounts,
    ) -> Result<(), StoreError> {
        for (&dimension, &amount) in amounts {
            query(
                "INSERT INTO execution_allocation
                    (application_id,root_id,node_id,dimension,ceiling,granted,free)
                   VALUES ($1,$2,$3,$4::text,$5,$5,$5)",
            )
            .bind(self.app)
            .bind(self.id)
            .bind(node)
            .bind(dimension)
            .bind(amount)
            .execute(&mut *conn)
            .await?;
        }
        Ok(())
    }

    async fn advance(self, conn: &mut PgConnection) -> Result<(), StoreError> {
        query("UPDATE execution_root SET revision=revision+1 WHERE (application_id,id)=($1,$2)")
            .bind(self.app)
            .bind(self.id)
            .execute(conn)
            .await?;
        Ok(())
    }
}
