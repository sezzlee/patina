use patina_contracts::{ApplicationId, RunId};
use sqlx::{PgConnection, query, query_as, query_scalar};
use uuid::Uuid;

use super::{Deadline, Node, Outcome, ResultOf, Root, StoreError, Tx, clock::Time};
use crate::{execution::RunFence, sessions::ActorScope};

#[derive(Clone, Copy)]
pub enum Wait {
    Human { expires_at: Time },
    Children,
    Limit { retry_at: Option<Time> },
    Funding { retry_at: Time },
    Provider { retry_at: Time },
    Retry { retry_at: Option<Time> },
}

impl Wait {
    fn fields(self) -> (&'static str, Option<Time>) {
        match self {
            Self::Human { expires_at } => ("human", Some(expires_at)),
            Self::Limit { retry_at } => ("limit", retry_at),
            Self::Children => ("children", None),
            Self::Funding { retry_at } => ("funding", Some(retry_at)),
            Self::Provider { retry_at } => ("provider", Some(retry_at)),
            Self::Retry { retry_at } => ("retry", retry_at),
        }
    }
}

#[derive(Clone, Copy)]
pub enum Transition {
    Prepare {
        fence: i64,
        until: Time,
    },
    Claim {
        fence: i64,
        until: Time,
        prepared: Option<i64>,
    },
    Park {
        fence: i64,
        generation: Uuid,
        wait: Wait,
    },
    Wake {
        generation: Uuid,
    },
    Release {
        fence: i64,
    },
    Complete {
        fence: i64,
    },
}

pub async fn transition(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root: Uuid,
    node: Uuid,
    event: Transition,
) -> ResultOf<()> {
    let root = Root::new(scope, root);
    if root.lock(tx, scope).await?.is_none() {
        return Ok(Outcome::NotFound);
    }
    let Some(guard) = Guard::new(tx, root, node).await? else {
        return Ok(Outcome::NotFound);
    };
    guard.apply(tx, event).await
}

pub async fn deadline(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root: Uuid,
    node: Uuid,
) -> ResultOf<Deadline> {
    let root = Root::new(scope, root);
    if root.lock(tx, scope).await?.is_none() {
        return Ok(Outcome::NotFound);
    }
    let Some(guard) = Guard::new(tx, root, node).await? else {
        return Ok(Outcome::NotFound);
    };
    Ok(guard
        .deadline(tx)
        .await?
        .map_or(Outcome::Stopped, Outcome::Applied))
}

/// Acquired before any operational run or team lock and valid only in that transaction.
pub(crate) struct Guard {
    pub(super) root: Root,
    pub(super) path: Vec<Node>,
}

impl Guard {
    pub(super) async fn new(
        conn: &mut PgConnection,
        root: Root,
        node: Uuid,
    ) -> Result<Option<Self>, StoreError> {
        let path = root.lineage(conn, node).await?;
        Ok((!path.is_empty()).then_some(Self { root, path }))
    }

    pub(crate) async fn workflow(
        conn: &mut PgConnection,
        app: ApplicationId,
        id: Uuid,
        workflow: Uuid,
    ) -> Result<Option<Self>, StoreError> {
        if sqlx::query(
            "SELECT FROM execution_root WHERE (application_id,id)=($1,$2)
            AND ledger_format=2 AND policy_version='root-ledger-v2' FOR NO KEY UPDATE SKIP LOCKED",
        )
        .bind(app.0)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .is_none()
        {
            return Ok(None);
        }
        // Harvest may stop any outstanding attempt. Lock those nodes together
        // with the driver's lineage before the workflow or invocation rows.
        let root = Root { app: app.0, id };
        let path = root
            .lock_path(conn, workflow, Some("workflow_step"))
            .await?;
        Ok((!path.is_empty()).then_some(Self { root, path }))
    }

    pub(crate) async fn candidate(
        conn: &mut PgConnection,
        app: Uuid,
        run: Uuid,
        node: Uuid,
        worker: Uuid,
    ) -> Result<Option<Self>, StoreError> {
        let Some(id) = query_scalar(
            "SELECT e.id FROM execution_node n JOIN execution_root e
               ON (e.application_id,e.id)=(n.application_id,n.root_id)
             WHERE (n.application_id,n.run_id,n.id)=($1,$2,$3) AND n.delegation_id IS NULL
               AND ((e.ledger_format=1 AND e.kind='run') OR (e.ledger_format=2 AND EXISTS (
                   SELECT FROM worker_registration w WHERE w.instance_id=$4 AND w.expires_at>statement_timestamp()
                   AND worker_supports_coordination(w.adapters)
                   AND (e.requires_planning IS NOT TRUE OR worker_supports_planning(w.adapters)))))
             FOR NO KEY UPDATE OF e SKIP LOCKED",
        )
        .bind(app)
        .bind(run)
        .bind(node)
        .bind(worker)
        .fetch_optional(&mut *conn)
        .await?
        else {
            return Ok(None);
        };
        Self::new(conn, Root { app, id }, node).await
    }

    pub(crate) async fn lock(
        conn: &mut PgConnection,
        app: ApplicationId,
        run: RunId,
    ) -> Result<Option<Self>, StoreError> {
        let Some((id, node)) = query_as::<_, (Uuid, Uuid)>(
            "SELECT e.id,r.execution_node_id FROM run r JOIN execution_root e
               ON (e.application_id,e.id)=(r.application_id,r.execution_root_id)
             WHERE (r.application_id,r.id)=($1,$2) AND r.execution_policy_version IN ('root-ledger-v1','root-ledger-v2')
             FOR NO KEY UPDATE OF e",
        )
        .bind(app.0)
        .bind(run.0)
        .fetch_optional(&mut *conn)
        .await?
        else {
            return Ok(None);
        };
        Self::new(conn, Root { app: app.0, id }, node)
            .await?
            .map(Some)
            .ok_or(StoreError::LedgerInvariant)
    }

    pub(crate) async fn for_fence(
        conn: &mut PgConnection,
        run: RunFence,
    ) -> Result<Option<Self>, StoreError> {
        Self::lock(conn, run.application_id, run.run_id).await
    }

    pub(crate) async fn deadline(
        &self,
        conn: &mut PgConnection,
    ) -> Result<Option<Deadline>, StoreError> {
        if !super::authority::live(conn, self.root, &self.path).await? {
            return Ok(None);
        }
        Ok(self.root.sample(conn).await?.deadline(&self.path))
    }

    pub(crate) async fn permits(
        &self,
        conn: &mut PgConnection,
        run: RunFence,
    ) -> Result<bool, StoreError> {
        let clock = self.root.sample(conn).await?;
        Ok(super::authority::live(conn, self.root, &self.path).await?
            && self.path[0].owns(i64::from(run.fence), clock.now)
            && clock.deadline(&self.path).is_some())
    }

    pub(crate) fn shared(&self) -> bool {
        self.node().funding.shared
    }

    pub(crate) fn root_stopped(&self) -> bool {
        self.node().funding.root_stopped
    }

    pub(crate) fn spend_limit(&self) -> Option<super::Dimension> {
        self.node().funding.spend_limit
    }

    pub(crate) fn is_root(&self) -> bool {
        self.node().id == self.root.id
    }

    pub(crate) fn authority(&self) -> Option<&patina_runtime::authority::Authority> {
        self.node().binding.as_deref()
    }

    fn can_split(&self) -> bool {
        use patina_runtime::authority::{Right, Subject};
        self.shared()
            && self.authority().is_some_and(|a| {
                a.permissions.rights.contains(&Right::Split)
                    && matches!(
                        a.subject,
                        Subject::Agent { .. } | Subject::Member { agent: Some(_), .. }
                    )
            })
    }

    pub(crate) fn owns_plan(&self) -> bool {
        self.node().run_id == Some(self.node().id)
            && !self.node().delegated
            && self.can_split()
            && self.authority().is_some_and(|a| {
                a.permissions
                    .rights
                    .contains(&patina_runtime::authority::Right::AmendOwnPlan)
            })
    }

    pub(crate) fn planning_tool(name: &str) -> bool {
        use patina_tools::plans::{AMEND, READ, START};
        matches!(name, READ | AMEND | START)
    }

    pub(crate) fn permits_tool(&self, name: &str, mutation: bool) -> bool {
        use patina_runtime::authority::{Native, Right, Search};
        use patina_tools::{ask_user, box_tools, children, delegate, problem, team};
        if Self::planning_tool(name) {
            return !mutation && self.owns_plan();
        }
        if name == children::NAME {
            return !mutation && self.can_split();
        }
        let Some(a) = self.authority() else {
            return true;
        };
        let p = &a.permissions;
        match name {
            ask_user::NAME => p.rights.contains(&Right::Ask),
            problem::NAME => p.rights.contains(&Right::Diagnose),
            delegate::NAME => self.shared() && !mutation && p.rights.contains(&Right::Delegate),
            team::NAME => {
                self.shared()
                    && matches!(a.subject, patina_runtime::authority::Subject::Member { .. })
            }
            "web_fetch" => {
                p.search == Search::Live
                    && p.domains.as_ref().is_none_or(|domains| !domains.is_empty())
            }
            box_tools::BASH | box_tools::EDIT | box_tools::WRITE => {
                mutation && p.native == Native::Full && p.rights.contains(&Right::Workspace)
            }
            box_tools::READ | box_tools::GREP | box_tools::GLOB => {
                !mutation && p.native == Native::Full && p.rights.contains(&Right::Workspace)
            }
            _ if name.starts_with("mcp_") => p.rights.iter().any(|right| {
                matches!(right,
                Right::Gateway{write,..}|Right::External{write,..} if !mutation || *write)
            }),
            _ => !mutation,
        }
    }

    pub(super) fn node(&self) -> &Node {
        &self.path[0]
    }

    async fn room(&self, conn: &mut PgConnection, now: Time) -> Result<bool, StoreError> {
        let (_, available) = self
            .root
            .slots(conn, &self.path, Some(self.node().id), now)
            .await?;
        Ok(available > 0)
    }

    pub(crate) async fn available(&self, conn: &mut PgConnection) -> Result<bool, StoreError> {
        let clock = self.root.sample(conn).await?;
        Ok(super::authority::live(conn, self.root, &self.path).await?
            && clock.deadline(&self.path).is_some()
            && self.spend_limit().is_none()
            && self.node().wait_generation.is_none()
            && self.room(conn, clock.now).await?)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Validate and apply one slot transition against a single clock sample"
    )]
    pub(crate) async fn apply(&self, conn: &mut PgConnection, event: Transition) -> ResultOf<()> {
        let node = self.node();
        let clock = self.root.sample(conn).await?;
        if !matches!(event, Transition::Release { .. })
            && (clock.deadline(&self.path).is_none()
                || !super::authority::live(conn, self.root, &self.path).await?)
        {
            return Ok(Outcome::Stopped);
        }
        let mut slot = None;
        let mut waiting = None;
        match event {
            Transition::Prepare { fence, until } | Transition::Claim { fence, until, .. } => {
                let prepared = if let Transition::Claim { prepared, .. } = event {
                    prepared
                } else {
                    None
                };
                if let Some(limit) = self.spend_limit() {
                    return Ok(Outcome::AllocationExceeded(limit));
                }
                if until <= clock.now || fence < 0 || node.wait_generation.is_some() {
                    return Ok(Outcome::Conflict);
                }
                if node.delegated {
                    if !matches!(event, Transition::Claim { prepared: None, .. })
                        || !self
                            .path
                            .iter()
                            .find(|n| !n.delegated)
                            .is_some_and(|n| n.owns(fence, clock.now))
                    {
                        return Ok(Outcome::FenceLost);
                    }
                } else {
                    if node.slot_state.as_deref() == Some("running") {
                        return Ok(Outcome::Busy);
                    }
                    let current = node
                        .slot_fence
                        .filter(|_| node.slot_expires_at.is_some_and(|t| t > clock.now));
                    if current != prepared {
                        return Ok(Outcome::FenceLost);
                    }
                    if !self.room(conn, clock.now).await? {
                        return Ok(Outcome::Busy);
                    }
                    slot = Some((
                        if matches!(event, Transition::Prepare { .. }) {
                            "preparing"
                        } else {
                            "running"
                        },
                        fence,
                        until,
                    ));
                }
            }
            Transition::Park {
                fence,
                generation,
                wait,
            } => {
                if !node.owns(fence, clock.now) {
                    return Ok(Outcome::FenceLost);
                }
                waiting = Some((generation, wait));
            }
            Transition::Wake { generation } => {
                if node.wait_generation != Some(generation) {
                    return Ok(Outcome::FenceLost);
                }
            }
            Transition::Release { fence } => {
                if node.slot_fence != Some(fence) {
                    return Ok(Outcome::FenceLost);
                }
            }
            Transition::Complete { fence } => {
                if !self
                    .path
                    .iter()
                    .find(|n| !n.delegated)
                    .is_some_and(|n| n.owns(fence, clock.now))
                {
                    return Ok(Outcome::FenceLost);
                }
            }
        }
        let start = matches!(event, Transition::Claim { .. } | Transition::Wake { .. });
        let complete = matches!(event, Transition::Complete { .. });
        // Wake ends the limit wait and clears its generation. The continuation
        // remains off the execution clock through queueing and box preparation.
        let keep_limit_pause = matches!(
            event,
            Transition::Wake { .. } | Transition::Prepare { .. } | Transition::Release { .. }
        );
        query(
            "UPDATE execution_node SET slot_state=$4,slot_fence=$5,slot_expires_at=$6,
                 state=CASE WHEN $11 THEN 'completed' WHEN $4='running' THEN 'running' ELSE 'open' END,
                 wait_generation=$7,retry_at=$9,
                 wait_kind=CASE WHEN $13 AND wait_kind IN ('limit','limit_queue') THEN 'limit_queue' ELSE $8 END,
                 execution_start_offset_us=coalesce(execution_start_offset_us,$10),
                 completed_at=CASE WHEN $11 THEN $12 ELSE completed_at END
             WHERE (application_id,root_id,id)=($1,$2,$3)")
            .bind(self.root.app).bind(self.root.id).bind(node.id).bind(slot.map(|s|s.0))
            .bind(slot.map(|s|s.1)).bind(slot.map(|s|s.2)).bind(waiting.map(|w|w.0))
            .bind(waiting.map(|w|w.1.fields().0)).bind(waiting.and_then(|w|w.1.fields().1))
            .bind(start.then_some(clock.used)).bind(complete).bind(clock.now).bind(keep_limit_pause)
            .execute(&mut *conn).await?;
        // An inline delegate borrows its owner's slot and wait generation.
        // There is only one operational run to enqueue on wake.
        if self.shared()
            && !node.delegated
            && matches!(
                event,
                Transition::Park {
                    wait: Wait::Limit { .. },
                    ..
                } | Transition::Wake { .. }
            )
        {
            query(
                "UPDATE execution_node SET wait_generation=$4,wait_kind=$5,retry_at=$6
                WHERE (application_id,root_id,parent_id)=($1,$2,$3) AND kind='delegate'
                  AND completed_at IS NULL AND cancel_requested_at IS NULL
                  AND wait_generation IS NOT DISTINCT FROM $7",
            )
            .bind(self.root.app)
            .bind(self.root.id)
            .bind(node.id)
            .bind(waiting.map(|w| w.0))
            .bind(waiting.map(|w| w.1.fields().0))
            .bind(waiting.and_then(|w| w.1.fields().1))
            .bind(node.wait_generation)
            .execute(&mut *conn)
            .await?;
        }
        self.root.tick(conn, &clock, start).await?;
        Ok(Outcome::Applied(()))
    }
}

impl Node {
    pub(super) fn owns(&self, fence: i64, now: Time) -> bool {
        self.slot_state.as_deref() == Some("running")
            && self.slot_fence == Some(fence)
            && self.slot_expires_at.is_some_and(|t| t > now)
    }
}

impl Root {
    // Report the most constrained subtree. A candidate already preparing
    // its box does not compete with itself when claiming the slot.
    pub(super) async fn slots(
        &self,
        conn: &mut PgConnection,
        path: &[Node],
        candidate: Option<Uuid>,
        now: Time,
    ) -> Result<(i32, i32), StoreError> {
        let ids: Vec<_> = path.iter().map(|n| n.id).collect();
        Ok(query_as(
            "WITH RECURSIVE subtree(ancestor,id,ceiling) AS (
               SELECT id,id,parallel_ceiling FROM execution_node
               WHERE (application_id,root_id)=($1,$2) AND id=ANY($3)
               UNION ALL
               SELECT t.ancestor,n.id,t.ceiling FROM subtree t JOIN execution_node n ON n.parent_id=t.id
               WHERE (n.application_id,n.root_id)=($1,$2)
             ), occupancy AS (
               SELECT t.ancestor,t.ceiling,count(*) FILTER (WHERE n.id IS DISTINCT FROM $4
                 AND (n.slot_state='running' OR (n.slot_state='preparing' AND n.slot_expires_at>$5)))::int AS active
               FROM subtree t JOIN execution_node n USING(id)
               WHERE (n.application_id,n.root_id)=($1,$2)
               GROUP BY t.ancestor,t.ceiling
             )
             SELECT active,greatest(ceiling-active,0) FROM occupancy
             ORDER BY ceiling-active,ceiling,ancestor LIMIT 1")
            .bind(self.app).bind(self.id).bind(ids).bind(candidate).bind(now).fetch_one(conn).await?)
    }
}
