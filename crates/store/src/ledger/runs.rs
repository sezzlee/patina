use patina_contracts::RunId;
use sqlx::{PgConnection, query, query_as, query_scalar};
use uuid::Uuid;

use super::{Deadline, Guard, Outcome, StoreError, Transition, clock::Time};
use crate::execution::RunFence;

pub(crate) enum PoolState {
    Stopped,
    WaitingOnCredit,
    Ready,
}

impl Guard {
    pub(crate) async fn workflow_root(
        conn: &mut PgConnection,
        scope: crate::sessions::ActorScope<'_>,
        id: patina_contracts::WorkflowId,
    ) -> Result<Option<Self>, StoreError> {
        let root = super::Root::new(scope, id.0);
        if !query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM execution_root
             WHERE (application_id,id,tenant_id,actor_id)=($1,$2,$3,$4)
               AND ledger_format=2 AND kind='workflow' FOR NO KEY UPDATE)",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(scope.tenant_id)
        .bind(scope.actor_id)
        .fetch_one(&mut *conn)
        .await?
        {
            return Ok(None);
        }
        Self::new(conn, root, id.0).await
    }

    pub(crate) async fn calls_blocked(&self, conn: &mut PgConnection) -> Result<bool, StoreError> {
        Ok(query_scalar(
            "SELECT EXISTS(SELECT FROM execution_allocation
              WHERE (application_id,root_id,node_id)=($1,$2,$2)
                AND dimension IN ('model_attempts','model_turns') AND mode='finite' AND free<=plan_model_reserved($1,$2))
             AND EXISTS(SELECT FROM run WHERE (application_id,execution_root_id)=($1,$2)
                AND status='waiting_mcp_task' AND limit_wait->>'reason'='model_calls'
                AND cancel_requested_at IS NULL)",
        )
        .bind(self.root.app)
        .bind(self.root.id)
        .fetch_one(conn)
        .await?)
    }

    // The grant has already increased free and held by its full amount.
    // Repayment is a separate debit in the same root-locked transaction so
    // the allocation trigger can verify the original grant delta.
    pub(crate) async fn resume_pool(
        &self,
        conn: &mut PgConnection,
    ) -> Result<PoolState, StoreError> {
        let clock = self.root.sample(conn).await?;
        if !self.is_root()
            || clock.reason().is_some()
            || !super::authority::live(conn, self.root, &self.path).await?
        {
            return Ok(PoolState::Stopped);
        }
        let root = self.root;
        let Some((paid, blocked)) = query_as::<_, (i64, bool)>(
            "UPDATE execution_root e SET credit_blocked=a.free<=e.credit_overshoot,
                   credit_overshoot=greatest(e.credit_overshoot-a.free,0)
             FROM execution_allocation a
             WHERE (e.application_id,e.id)=($1,$2) AND e.ledger_format=2 AND e.state='open'
               AND (a.application_id,a.root_id,a.node_id,a.dimension)=($1,$2,$2,'credit')
               AND e.cancel_requested_at IS NULL AND e.stop_reason IS NULL
               AND EXISTS (SELECT FROM execution_node WHERE (application_id,root_id)=($1,$2)
                           AND completed_at IS NULL AND cancel_requested_at IS NULL)
               AND NOT EXISTS (SELECT FROM execution_charge WHERE (application_id,root_id)=($1,$2)
                               AND state='estimated')
             RETURNING old.credit_overshoot-e.credit_overshoot,e.credit_blocked",
        )
        .bind(root.app)
        .bind(root.id)
        .fetch_optional(&mut *conn)
        .await?
        else {
            return Ok(PoolState::Stopped);
        };
        if paid > 0 {
            root.pay_overshoot(conn, paid).await?;
        }
        if blocked {
            return Ok(PoolState::WaitingOnCredit);
        }
        root.tick(conn, &clock, true).await?;
        Ok(PoolState::Ready)
    }

    pub(crate) async fn exhaustion(
        &self,
        conn: &mut PgConnection,
    ) -> Result<Option<patina_contracts::v1::RunFailure>, StoreError> {
        let reason: Option<String> = query_scalar(
            "SELECT stop_reason FROM execution_root WHERE (application_id,id)=($1,$2)",
        )
        .bind(self.root.app)
        .bind(self.root.id)
        .fetch_one(&mut *conn)
        .await?;
        let clock = self.root.sample(conn).await?;
        let reason = match reason.as_deref().or_else(|| clock.reason()) {
            Some("wall") => patina_contracts::v1::FailureReason::Wall,
            Some("execution") => patina_contracts::v1::FailureReason::Execution,
            Some("human_wait") => patina_contracts::v1::FailureReason::HumanWait,
            _ => return Ok(None),
        };
        Ok(Some(patina_contracts::v1::RunFailure {
            code: patina_contracts::v1::FailureCode::ResourceExhausted,
            reason: Some(reason),
            message: "The execution reached its time limit.".into(),
        }))
    }

    pub(crate) async fn prepare(
        &self,
        conn: &mut PgConnection,
        run: RunFence,
    ) -> Result<bool, StoreError> {
        let (fence, until) = query_as(
            "SELECT e.revision,r.box_preparation_expires_at FROM execution_root e JOIN run r
             ON (r.application_id,r.execution_root_id)=(e.application_id,e.id)
             WHERE (r.application_id,r.id)=($1,$2)",
        )
        .bind(self.root.app)
        .bind(run.run_id.0)
        .fetch_one(&mut *conn)
        .await?;
        Ok(self
            .apply(conn, Transition::Prepare { fence, until })
            .await?
            == Outcome::Applied(()))
    }

    pub(crate) async fn claimed(
        mut self,
        conn: &mut PgConnection,
        run: RunFence,
        prepared: bool,
    ) -> Result<Option<Deadline>, StoreError> {
        let until = query_scalar(
            "SELECT lease_expires_at FROM run WHERE (application_id,id,fence)=($1,$2,$3)",
        )
        .bind(self.root.app)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_one(&mut *conn)
        .await?;
        let conversion = if prepared {
            let Some(fence) = self.node().slot_fence else {
                return Ok(None);
            };
            Some(fence)
        } else {
            None
        };
        if self
            .apply(
                conn,
                Transition::Claim {
                    fence: i64::from(run.fence),
                    until,
                    prepared: conversion,
                },
            )
            .await?
            != Outcome::Applied(())
        {
            return Ok(None);
        }
        // The first claim pins a local offset that the pre-claim path did not have.
        if self.node().execution_start_offset_us.is_none() {
            self.path[0].execution_start_offset_us=query_scalar(
                "SELECT execution_start_offset_us FROM execution_node WHERE (application_id,root_id,id)=($1,$2,$3)")
                .bind(self.root.app).bind(self.root.id).bind(self.node().id).fetch_one(&mut *conn).await?;
        }
        self.set_deadline(conn, run.run_id).await
    }

    async fn set_deadline(
        &self,
        conn: &mut PgConnection,
        run: RunId,
    ) -> Result<Option<Deadline>, StoreError> {
        let Some(deadline) = self.deadline(conn).await? else {
            return Ok(None);
        };
        query("UPDATE run SET execution_deadline_at=$3 WHERE (application_id,id)=($1,$2)")
            .bind(self.root.app)
            .bind(run.0)
            .bind(deadline.at)
            .execute(conn)
            .await?;
        Ok(Some(deadline))
    }

    pub(crate) async fn renew(
        &self,
        conn: &mut PgConnection,
        run: RunFence,
    ) -> Result<bool, StoreError> {
        if !self.permits(conn, run).await? {
            return Ok(false);
        }
        Ok(query(
            "UPDATE execution_node n SET slot_expires_at=r.lease_expires_at FROM run r
            WHERE (n.application_id,n.root_id,n.id)=($1,$2,$3) AND n.slot_state='running'
            AND (r.application_id,r.execution_node_id,r.fence)=(n.application_id,n.id,n.slot_fence)
            AND r.fence=$4 AND r.lease_expires_at>clock_timestamp()",
        )
        .bind(self.root.app)
        .bind(self.root.id)
        .bind(self.node().id)
        .bind(run.fence)
        .execute(conn)
        .await?
        .rows_affected()
            == 1)
    }

    pub(crate) async fn sync_wait(
        &self,
        conn: &mut PgConnection,
        run: RunId,
        parking: Option<i32>,
    ) -> Result<bool, StoreError> {
        let clock = self.root.sample(conn).await?;
        if !super::authority::live(conn, self.root, &self.path).await?
            || clock.deadline(&self.path).is_none()
            || parking.is_some_and(|f| !self.node().owns(i64::from(f), clock.now))
        {
            return Ok(false);
        }
        let (generation,expires):(Option<Uuid>,Option<Time>)=query_as(
            "SELECT r.wait_generation,(SELECT max(expires_at) FROM run_input i
               WHERE (i.application_id,i.run_id,i.wait_generation)=(r.application_id,r.id,r.wait_generation)
               AND i.state='open')
             FROM run r WHERE (application_id,id)=($1,$2)")
            .bind(self.root.app).bind(run.0).fetch_one(&mut *conn).await?;
        if self.node().wait_generation.is_some() && self.node().wait_generation != generation {
            return Ok(false);
        }
        query("UPDATE execution_node SET state='open',slot_state=NULL,slot_fence=NULL,slot_expires_at=NULL,
               wait_kind=CASE WHEN $4::timestamptz IS NOT NULL THEN 'human' END,
               retry_at=$4,wait_generation=CASE WHEN $4 IS NOT NULL THEN $5::uuid END
               WHERE (application_id,root_id,id)=($1,$2,$3)")
            .bind(self.root.app).bind(self.root.id).bind(self.node().id).bind(expires).bind(generation)
            .execute(&mut *conn).await?;
        self.root.tick(conn, &clock, false).await?;
        Ok(expires.is_some() || self.set_deadline(conn, run).await?.is_some())
    }

    pub(crate) async fn finish(
        &self,
        conn: &mut PgConnection,
        run: RunFence,
        success: bool,
    ) -> Result<bool, StoreError> {
        let fence = i64::from(run.fence);
        if self.node().slot_fence != Some(fence) {
            return Ok(false);
        }
        if !self.split_attention(conn).await? && success {
            return Ok(
                self.apply(conn, Transition::Complete { fence }).await? == Outcome::Applied(())
            );
        }
        self.retire(conn).await?;
        Ok(true)
    }

    pub(crate) async fn retire(&self, conn: &mut PgConnection) -> Result<(), StoreError> {
        if self.node().state == "completed" || self.node().released {
            return Ok(());
        }
        // A failed team turn cannot leave a live wake depending on its
        // authority. A successful turn uses Complete and may outlive its lead.
        if matches!(
            self.authority().map(|a| &a.subject),
            Some(patina_runtime::authority::Subject::Member { .. })
        ) && query_scalar::<_, bool>(
            "SELECT stopped FROM team_turn WHERE (application_id,run_id)=($1,$2)",
        )
        .bind(self.root.app)
        .bind(self.node().id)
        .fetch_optional(&mut *conn)
        .await?
        .unwrap_or(false)
        {
            self.cancel(conn).await?;
        }
        self.retire_nodes(conn, &[self.node().id]).await
    }

    pub(super) async fn retire_nodes(
        &self,
        conn: &mut PgConnection,
        ids: &[Uuid],
    ) -> Result<(), StoreError> {
        let clock = self.root.sample(conn).await?;
        self.retire_at(conn, ids, &clock).await
    }

    pub(crate) async fn finish_answer(
        &self,
        conn: &mut PgConnection,
        generation: Uuid,
        success: bool,
    ) -> Result<bool, StoreError> {
        if self.node().wait_generation != Some(generation) {
            return Ok(false);
        }
        if self.split_attention(conn).await? || !success {
            self.retire(conn).await?;
        } else {
            // History can take time to append. Use one final clock sample for
            // both the deadline check and retirement, just as Complete does.
            let clock = self.root.sample(conn).await?;
            if clock.deadline(&self.path).is_none()
                || !super::authority::live(conn, self.root, &self.path).await?
            {
                return Ok(false);
            }
            self.retire_at(conn, &[self.node().id], &clock).await?;
        }
        Ok(true)
    }

    async fn retire_at(
        &self,
        conn: &mut PgConnection,
        ids: &[Uuid],
        clock: &super::clock::Clock,
    ) -> Result<(), StoreError> {
        query("UPDATE execution_node SET state='completed',completed_at=$4,slot_state=NULL,slot_fence=NULL,
               slot_expires_at=NULL,wait_generation=NULL,wait_kind=NULL,retry_at=NULL
               WHERE (application_id,root_id)=($1,$2) AND completed_at IS NULL
                 AND (id=ANY($3) OR ($5 AND kind='delegate' AND parent_id=ANY($3)))")
            .bind(self.root.app).bind(self.root.id).bind(ids).bind(clock.now).bind(self.shared())
            .execute(&mut *conn).await?;
        self.root.tick(conn, clock, false).await
    }

    pub(crate) async fn release_preparation(
        &self,
        conn: &mut PgConnection,
        candidate: &crate::box_capacity::BoxCandidate,
    ) -> Result<(), StoreError> {
        if self.node().slot_state.as_deref() != Some("preparing") {
            return Ok(());
        }
        // A retry can reuse the prospective run fence, but never the preparation id.
        let row: Option<(Option<Uuid>, bool)> = query_as(
            "SELECT box_preparation_id,status IN ('failed','needs_attention') FROM run
             WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE",
        )
        .bind(self.root.app)
        .bind(candidate.identity.run_id.0)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((None, terminal)) = row {
            if terminal {
                self.retire(conn).await?;
            } else if let Some(fence) = self.node().slot_fence {
                self.apply(conn, Transition::Release { fence }).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn recovered(
        &self,
        conn: &mut PgConnection,
        run: RunId,
    ) -> Result<(), StoreError> {
        let (fence, terminal): (i32, bool) = query_as(
            "SELECT fence-1,status NOT IN ('queued','waiting_mcp_task')
            FROM run WHERE (application_id,id)=($1,$2)",
        )
        .bind(self.root.app)
        .bind(run.0)
        .fetch_one(&mut *conn)
        .await?;
        if self.node().slot_fence != Some(i64::from(fence)) {
            return Err(StoreError::LedgerInvariant);
        }
        if terminal {
            self.split_attention(conn).await?;
            self.retire(conn).await?;
        } else {
            self.apply(
                conn,
                Transition::Release {
                    fence: i64::from(fence),
                },
            )
            .await?;
        }
        Ok(())
    }
}

impl super::Root {
    async fn pay_overshoot(self, conn: &mut PgConnection, paid: i64) -> Result<(), StoreError> {
        query(
            "UPDATE execution_allocation SET free=free-$3,consumed=consumed+$3,revision=revision+1
               WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'credit')",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(paid)
        .execute(&mut *conn)
        .await?;
        query("UPDATE credit_budget b SET held=b.held-$3,committed=b.committed+$3
               FROM execution_root e WHERE (e.application_id,e.id)=($1,$2)
                 AND (b.application_id,b.tenant_id,b.period_start)=(e.application_id,e.tenant_id,e.period_start)")
            .bind(self.app).bind(self.id).bind(paid).execute(&mut *conn).await?;
        // Attribute partial payments to the oldest unsettled excess first.
        // Keep each call's original measurement and observed overshoot intact.
        let applied:i64 = query_scalar(
            "WITH outstanding AS (
                SELECT id,settled_at,observed_overshoot-overshoot_paid AS due
                FROM execution_charge WHERE (application_id,root_id)=($1,$2)
                  AND kind='model' AND observed_overshoot>overshoot_paid
             ), shares AS (
                SELECT id,least(due,greatest(0,$3::bigint-coalesce(sum(due) OVER
                    (ORDER BY settled_at,id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0)))::bigint AS amount
                FROM outstanding
             ), payments AS (
                UPDATE execution_charge c SET overshoot_paid=overshoot_paid+s.amount,revision=revision+1
                FROM shares s WHERE (c.application_id,c.root_id,c.id)=($1,$2,s.id) AND s.amount>0
                RETURNING c.operator_call_id,s.amount
             ), projected AS (
                UPDATE model_call_credit h SET committed=committed+p.amount,
                       observed_overshoot=observed_overshoot-p.amount
                FROM payments p WHERE (h.application_id,h.call_id)=($1,p.operator_call_id) AND h.ledger_projection
                RETURNING h.run_id
             ), refreshed AS (
                UPDATE credit_reservation SET revision=revision+1,visible_until=clock_timestamp()+credit_review_window()
                WHERE application_id=$1 AND ledger_projection AND run_id IN (SELECT run_id FROM projected)
             )
             SELECT coalesce(sum(amount),0)::bigint FROM payments",
        ).bind(self.app).bind(self.id).bind(paid).fetch_one(conn).await?;
        if applied != paid {
            return Err(StoreError::LedgerInvariant);
        }
        Ok(())
    }
}
