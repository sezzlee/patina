use patina_contracts::{ApplicationId, RunId};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use tracing::warn;
use uuid::Uuid;

use super::{
    Guard, Outcome, Release, ResultOf, Root, StoreError, Tx, close_root, provider, release_child,
};
use crate::session::sessions::ActorScope;

pub async fn cancel(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root: Uuid,
    node: Uuid,
) -> ResultOf<()> {
    let root = Root::new(scope, root);
    if root.lock(tx, scope).await?.is_none() {
        return Ok(Outcome::NotFound);
    }
    let Some(guard) = Guard::new(tx, root, node).await? else {
        return Ok(Outcome::NotFound);
    };
    guard.cancel(tx).await
}

impl Guard {
    pub(crate) async fn cancel(&self, conn: &mut PgConnection) -> ResultOf<()> {
        let root = self.root;
        let clock = root.sample(conn).await?;
        if self.node().id == root.id {
            if self.node().state=="completed" && !query_scalar::<_,bool>(
                "SELECT EXISTS(SELECT FROM execution_node WHERE (application_id,root_id)=($1,$2) AND completed_at IS NULL)")
                 .bind(root.app).bind(root.id).fetch_one(&mut *conn).await? {
                return Ok(Outcome::Replayed(()));
            }
            if !root
                .stop(conn, &clock, clock.reason().unwrap_or("cancelled"))
                .await?
            {
                return Ok(Outcome::Replayed(()));
            }
        } else {
            let changed = query(
                "UPDATE execution_node SET cancel_requested_at=$4
                WHERE (application_id,root_id,id)=($1,$2,$3) AND cancel_requested_at IS NULL
                  AND (completed_at IS NULL OR (released_at IS NULL AND EXISTS (
                    SELECT FROM execution_node WHERE (application_id,root_id,parent_id)=($1,$2,$3)
                      AND released_at IS NULL)))",
            )
            .bind(root.app)
            .bind(root.id)
            .bind(self.node().id)
            .bind(clock.now)
            .execute(&mut *conn)
            .await?;
            if changed.rows_affected() == 0 {
                return Ok(Outcome::Replayed(()));
            }
            root.tick(conn, &clock, false).await?;
        }
        Ok(Outcome::Applied(()))
    }
}

impl Root {
    async fn stop(
        self,
        conn: &mut PgConnection,
        clock: &super::clock::Clock,
        reason: &str,
    ) -> Result<bool, StoreError> {
        let changed = query(
            "UPDATE execution_root SET state='cancelling',cancel_requested_at=$3,stop_reason=$4
            WHERE (application_id,id)=($1,$2) AND state='open' AND cancel_requested_at IS NULL",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(clock.now)
        .bind(reason)
        .execute(&mut *conn)
        .await?;
        if changed.rows_affected() == 0 {
            return Ok(false);
        }
        self.tick(conn, clock, false).await?;
        Ok(true)
    }
}

/// Stop expired roots before attempting any operational cancellation. A slow
/// descendant must not delay the barrier for other work in the same tree.
pub async fn sweep(pool: &PgPool, app: Option<ApplicationId>) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    let due:Vec<(Uuid,Uuid)>=query_as(
        "SELECT application_id,id FROM execution_root r WHERE ($1::uuid IS NULL OR application_id=$1)
          AND ledger_format=2 AND state='open' AND EXISTS (SELECT FROM execution_node n
              WHERE (n.application_id,n.root_id)=(r.application_id,r.id) AND completed_at IS NULL)
          AND (wall_deadline_at<=statement_timestamp()
          OR execution_limit_us-execution_used_us<=greatest(0,extract(epoch FROM statement_timestamp()-running_since)*1000000)
          OR (human_since IS NOT NULL AND (human_wait_limit_us-human_wait_used_us<=extract(epoch FROM statement_timestamp()-human_since)*1000000
              OR EXISTS(SELECT FROM execution_node n WHERE (n.application_id,n.root_id)=(r.application_id,r.id)
                   AND n.wait_kind='human' AND n.retry_at<=statement_timestamp()))))
         ORDER BY wall_deadline_at,application_id,id LIMIT 100 FOR UPDATE SKIP LOCKED")
        .bind(app.map(|a|a.0)).fetch_all(&mut *tx).await?;
    let mut count = 0;
    for (app, id) in due {
        let root = Root { app, id };
        let clock = root.sample(&mut tx).await?;
        if let Some(reason) = clock.reason() {
            count += u64::from(root.stop(&mut tx, &clock, reason).await?);
        } else {
            root.tick(&mut tx, &clock, false).await?;
        }
    }
    tx.commit().await?;
    Ok(count)
}

/// Process one bounded batch, deepest first. Live attempts retain their
/// liability until the worker acknowledges cancellation or loses its lease.
pub async fn drain(pool: &PgPool, scope: ActorScope<'_>, id: Uuid) -> ResultOf<u64> {
    let root = Root::new(scope, id);
    let mut tx = pool.begin().await?;
    let Some(reservation) = root.lock(&mut tx, scope).await? else {
        return Ok(Outcome::NotFound);
    };
    // A terminal owner or parked answer can predate automatic plan finalization.
    // A queued owner being reclaimed still needs its plan and reservations.
    query("UPDATE execution_plan p SET state='closed',closed_at=clock_timestamp()
               FROM execution_node n
               WHERE (p.application_id,p.root_id)=($1,$2) AND p.state='open'
                 AND (n.application_id,n.root_id,n.id)=($1,$2,p.owner_node_id)
                 AND ($3 OR n.completed_at IS NOT NULL OR n.cancel_requested_at IS NOT NULL
                    OR EXISTS (SELECT FROM run_agent_checkpoint c
                        WHERE (c.application_id,c.run_id,c.split_answer_generation)=($1,p.owner_run_id,n.wait_generation)))")
            .bind(root.app).bind(id).bind(reservation.stopped).execute(&mut *tx).await?;
    if reservation.state == "closed" {
        return Ok(Outcome::Replayed(0));
    }
    let nodes: Vec<Uuid> = query_scalar(
        "WITH RECURSIVE stopping(id,depth) AS (
            SELECT id,depth FROM execution_node WHERE (application_id,root_id)=($1,$2)
             AND released_at IS NULL AND (($3 AND id=root_id) OR cancel_requested_at IS NOT NULL)
            UNION
            SELECT n.id,n.depth FROM execution_node n JOIN stopping s ON n.parent_id=s.id
             WHERE (n.application_id,n.root_id)=($1,$2) AND n.released_at IS NULL
         ), work AS (
            SELECT id FROM stopping
            UNION
            SELECT id FROM execution_node WHERE (application_id,root_id)=($1,$2)
              AND id<>root_id AND completed_at IS NOT NULL AND released_at IS NULL
         ) SELECT n.id FROM work w JOIN execution_node n ON n.id=w.id
           WHERE (n.application_id,n.root_id)=($1,$2)
           ORDER BY n.drain_visited_at NULLS FIRST,n.depth DESC,n.id LIMIT 32",
    )
    .bind(root.app)
    .bind(id)
    .bind(reservation.stopped)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let mut count = 0;
    for node in nodes {
        count += u64::from(root.drain_node(pool, scope, node).await?);
    }
    let finished = query_scalar::<_, bool>(
        "SELECT NOT EXISTS(SELECT FROM execution_node WHERE (application_id,root_id)=($1,$2)
              AND completed_at IS NULL)",
    )
    .bind(root.app)
    .bind(root.id)
    .fetch_one(pool)
    .await?;
    if reservation.stopped || finished {
        let mut tx = pool.begin().await?;
        close_root(&mut tx, scope, id).await?;
        tx.commit().await?;
    }
    Ok(Outcome::Applied(count))
}

impl Root {
    // Cancellation can drain even when no driver is polling. Keep the
    // driver live until the last attempt and its provider receipts drain.
    async fn stop_workflow(self, tx: &mut Tx<'_>, id: Uuid) -> Result<bool, StoreError> {
        let waiting: bool = query_scalar(
            "SELECT EXISTS(SELECT FROM execution_node
            WHERE (application_id,root_id,parent_id)=($1,$2,$3) AND released_at IS NULL)",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(id)
        .fetch_one(&mut **tx)
        .await?;
        if waiting {
            return Ok(true);
        }
        crate::coordination::workflows::finish_stopped(
            tx,
            ApplicationId(self.app),
            self.id,
            patina_contracts::WorkflowId(id),
        )
        .await
        .map_err(StoreError::from)
    }

    async fn drain_node(
        self,
        pool: &PgPool,
        scope: ActorScope<'_>,
        id: Uuid,
    ) -> Result<bool, StoreError> {
        let mut tx = pool.begin().await?;
        self.lock(&mut tx, scope).await?;
        let Some(guard) = Guard::new(&mut tx, self, id).await? else {
            return Ok(false);
        };
        let node = guard.node();
        if node.released {
            return Ok(false);
        }
        query("UPDATE execution_node SET drain_visited_at=clock_timestamp() WHERE (application_id,root_id,id)=($1,$2,$3)")
            .bind(self.app).bind(self.id).bind(id).execute(&mut *tx).await?;
        let run = node.run_id.filter(|_| !node.delegated).map(RunId);
        let mut running = false;
        if let Some(run) = run {
            guard.lock_split_runs(&mut tx).await?;
            crate::waits::mcp_tasks::lock_input_workflow(&mut tx, scope.application_id, run)
                .await?;
            let attention:bool=query_scalar("SELECT status='needs_attention' FROM run WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
                .bind(self.app).bind(run.0).fetch_optional(&mut *tx).await?.unwrap_or(false);
            if node.state != "completed" && !attention {
                crate::run::runs::cancel_operational(&mut tx, scope.application_id, run).await?;
            }
            if guard.split_attention(&mut tx).await? {
                guard.retire(&mut tx).await?;
            }
            running=query_scalar("SELECT EXISTS(SELECT FROM run WHERE (application_id,id)=($1,$2) AND status IN ('running','needs_attention'))")
                .bind(self.app).bind(run.0).fetch_one(&mut *tx).await?;
        }
        if node.run_id.is_none() && node.state != "completed" {
            running = self.stop_workflow(&mut tx, id).await?;
        }
        if !running {
            guard.retire(&mut tx).await?;
            if id != self.id {
                let reason = if node.state == "completed" {
                    Release::Completed
                } else {
                    Release::Cancelled
                };
                release_child(&mut tx, scope, self.id, id, reason).await?;
            }
        }
        tx.commit().await?;
        if let Some(run) = run.or_else(|| node.run_id.map(RunId)) {
            provider::recover_abandoned(pool, scope.application_id, run).await?;
        }
        Ok(!running)
    }
}

pub(crate) async fn maintain(pool: &PgPool, app: Option<ApplicationId>) -> Result<(), StoreError> {
    sweep(pool, app).await?;
    let roots: Vec<(Uuid, Uuid, String, String)> = query_as(
        "SELECT application_id,id,tenant_id,actor_id FROM execution_root r
         WHERE ($1::uuid IS NULL OR application_id=$1) AND ledger_format=2 AND state<>'closed'
           AND (state='cancelling' OR NOT EXISTS(SELECT FROM execution_node n
                WHERE (n.application_id,n.root_id)=(r.application_id,r.id) AND n.completed_at IS NULL)
              OR EXISTS(SELECT FROM execution_node n
                WHERE (n.application_id,n.root_id)=(r.application_id,r.id)
                 AND (n.cancel_requested_at IS NOT NULL OR (n.completed_at IS NOT NULL AND n.id<>n.root_id)) AND n.released_at IS NULL))
         ORDER BY cancel_requested_at,application_id,id LIMIT 100",
    )
    .bind(app.map(|a| a.0))
    .fetch_all(pool)
    .await?;
    for (app, id, tenant, actor) in roots {
        let scope = ActorScope {
            application_id: ApplicationId(app),
            tenant_id: &tenant,
            actor_id: &actor,
        };
        match drain(pool, scope, id).await {
            Err(error) if !unavailable(&error) => {
                // The worker only prints this module's target from the store.
                warn!(target: "patina_store::execution", root_id = %id, %error, "execution root maintenance failed");
            }
            outcome => {
                outcome?;
            }
        }
    }
    Ok(())
}

// An outage fails every root alike, while any other error belongs to one root
// and must not keep the rest from closing.
fn unavailable(error: &StoreError) -> bool {
    use sqlx::Error::{Io, PoolClosed, PoolTimedOut, Protocol, Tls, WorkerCrashed};
    matches!(
        error,
        StoreError::Query(Io(_) | Tls(_) | Protocol(_) | PoolTimedOut | PoolClosed | WorkerCrashed)
    )
}
