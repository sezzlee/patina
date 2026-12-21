use sqlx::{Acquire, PgConnection, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{StoreError, sessions::ActorScope};

use super::{Dimension, Outcome, ResultOf, Root, Tx, finish};

#[derive(Clone, Copy)]
pub enum Release<'a> {
    Completed,
    Cancelled,
    Surrender {
        authority_digest: &'a [u8],
        revision: i64,
    },
}

pub async fn release_child(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root_id: Uuid,
    node: Uuid,
    reason: Release<'_>,
) -> ResultOf<()> {
    let mut save = tx.begin().await?;
    let result = Root::new(scope, root_id)
        .release(&mut save, scope, node, reason)
        .await;
    finish(save, result).await
}

pub async fn close_root(tx: &mut Tx<'_>, scope: ActorScope<'_>, root_id: Uuid) -> ResultOf<()> {
    let mut save = tx.begin().await?;
    let result = Root::new(scope, root_id).close(&mut save, scope).await;
    finish(save, result).await
}

impl Root {
    async fn release(
        self,
        conn: &mut PgConnection,
        scope: ActorScope<'_>,
        node: Uuid,
        reason: Release<'_>,
    ) -> ResultOf<()> {
        let Some(root) = self.lock(conn, scope).await? else {
            return Ok(Outcome::NotFound);
        };
        let path = self.lineage(conn, node).await?;
        let Some((child, ancestors)) = path.split_first() else {
            return Ok(Outcome::NotFound);
        };
        if ancestors.is_empty() {
            return Ok(Outcome::NotFound);
        }
        if child.released {
            return Ok(Outcome::Replayed(()));
        }
        if root.state == "closed" {
            return Ok(Outcome::Stopped);
        }
        let terminal = match reason {
            Release::Surrender {
                authority_digest,
                revision,
            } => {
                if child.authority_digest != authority_digest {
                    return Ok(Outcome::NotFound);
                }
                if root.revision != revision {
                    return Ok(Outcome::Conflict);
                }
                None
            }
            Release::Completed => Some("completed"),
            Release::Cancelled => Some("cancelled"),
        };
        if terminal.is_some() {
            let has_children = query_scalar::<_,bool>(
                "SELECT EXISTS (SELECT FROM execution_node WHERE (application_id,root_id,parent_id)=($1,$2,$3)
                 AND released_at IS NULL) OR EXISTS (SELECT FROM execution_charge WHERE (application_id,root_id,node_id)=($1,$2,$3)
                 AND state IN ('authorized','dispatched') AND $4)")
                .bind(self.app).bind(self.id).bind(node).bind(root.policy_version==crate::execution::AUTHORITY).fetch_one(&mut *conn).await?;
            if child.slot_state.is_some() || child.state == "running" || has_children {
                return Ok(Outcome::Busy);
            }
        }

        // A draining intermediate node passes the return through. The root
        // retains unused funds even while cancelling, until final closure.
        let mut target = self.id;
        let mut through = Vec::new();
        for ancestor in ancestors {
            if ancestor.id == self.id || !ancestor.stopped {
                target = ancestor.id;
                break;
            }
            through.push(ancestor.id);
        }
        let amounts = self.return_free(conn, node).await?;
        if amounts.is_empty() && terminal.is_none() {
            return Ok(Outcome::Replayed(()));
        }
        for (dimension, amount) in amounts {
            let changed = query(
                "UPDATE execution_allocation SET allocated_below=allocated_below-$5,
                    free=free+CASE WHEN node_id=$3 THEN $5::bigint ELSE 0 END,
                    returned=returned+CASE WHEN node_id=$3 THEN 0 ELSE $5::bigint END,
                    revision=revision+1
                 WHERE (application_id,root_id,dimension)=($1,$2,$4::text)
                   AND (node_id=$3 OR node_id=ANY($6)) AND allocated_below >= $5",
            )
            .bind(self.app)
            .bind(self.id)
            .bind(target)
            .bind(dimension)
            .bind(amount)
            .bind(&through)
            .execute(&mut *conn)
            .await?
            .rows_affected();
            if changed != through.len() as u64 + 1 {
                return Err(StoreError::LedgerInvariant);
            }
        }
        if let Some(state) = terminal {
            if root.ledger_format == 1 && root.policy_version == crate::execution::AUTHORITY {
                query("UPDATE credit_reservation SET status='released',revision=revision+1,
                           visible_until=clock_timestamp()+credit_review_window()
                       WHERE (application_id,run_id)=($1,$2) AND ledger_projection AND status='reserved'")
                    .bind(self.app).bind(node).execute(&mut *conn).await?;
            }
            let clock = self.sample(conn).await?;
            self.complete(conn, node, state).await?;
            self.tick(conn, &clock, false).await?;
        } else {
            self.advance(conn).await?;
        }
        Ok(Outcome::Applied(()))
    }

    async fn return_free(
        self,
        conn: &mut PgConnection,
        node: Uuid,
    ) -> Result<Vec<(Dimension, i64)>, StoreError> {
        Ok(query_as(
            "UPDATE execution_allocation SET free=0,returned=returned+free,revision=revision+1
             WHERE (application_id,root_id,node_id)=($1,$2,$3) AND free>0 AND (dimension<>'credit' OR EXISTS(SELECT FROM execution_root WHERE (application_id,id)=($1,$2) AND ledger_format=1))
             RETURNING dimension::text,old.free",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(node)
        .fetch_all(conn)
        .await?)
    }

    async fn complete(
        self,
        conn: &mut PgConnection,
        node: Uuid,
        state: &str,
    ) -> Result<(), StoreError> {
        query("UPDATE execution_node SET state=$4,completed_at=coalesce(completed_at,statement_timestamp()),
                released_at=statement_timestamp(),cancel_requested_at=CASE WHEN $4='cancelled'
                THEN coalesce(cancel_requested_at,statement_timestamp()) ELSE cancel_requested_at END
               WHERE (application_id,root_id,id)=($1,$2,$3) AND released_at IS NULL")
            .bind(self.app).bind(self.id).bind(node).bind(state).execute(conn).await?;
        Ok(())
    }

    async fn close(self, conn: &mut PgConnection, scope: ActorScope<'_>) -> ResultOf<()> {
        let Some(root) = self.lock(conn, scope).await? else {
            return Ok(Outcome::NotFound);
        };
        if root.state == "closed" {
            return Ok(Outcome::Replayed(()));
        }
        let busy = query_scalar::<_,bool>(
            "SELECT EXISTS (SELECT FROM execution_node WHERE (application_id,root_id)=($1,$2)
                 AND (slot_state IS NOT NULL OR state='running' OR (id<>root_id AND released_at IS NULL)
                      OR ($3 AND completed_at IS NULL)))
             OR EXISTS (SELECT FROM run WHERE (application_id,execution_root_id)=($1,$2) AND execution_policy_version='root-ledger-v2' AND status='needs_attention')
             OR EXISTS (SELECT FROM execution_plan WHERE (application_id,root_id)=($1,$2) AND state='open')
             OR EXISTS (SELECT FROM execution_plan_reservation WHERE (application_id,root_id)=($1,$2))
             OR EXISTS (SELECT FROM execution_plan_call WHERE (application_id,root_id)=($1,$2))
             OR EXISTS (SELECT FROM execution_charge WHERE (application_id,root_id)=($1,$2)
                 AND (state IN ('authorized','dispatched') OR ($3 AND state='estimated')))
             OR EXISTS (SELECT FROM execution_allocation WHERE (application_id,root_id,node_id)=($1,$2,$2)
                 AND (allocated_below>0 OR pending>0))")
            .bind(self.app).bind(self.id).bind(root.ledger_format==2).fetch_one(&mut *conn).await?;
        if root.clock_active || busy {
            return Ok(Outcome::Busy);
        }
        self.complete(conn, self.id, "completed").await?;
        query(
            "UPDATE execution_root SET state='closed',closed_at=clock_timestamp()
               WHERE (application_id,id)=($1,$2) AND closed_at IS NULL RETURNING id",
        )
        .bind(self.app)
        .bind(self.id)
        .fetch_one(&mut *conn)
        .await?;
        if root.ledger_format == 2 {
            query(
                "SELECT FROM team_job WHERE (application_id,execution_root_id,id)=($1,$2,$2)
                 AND NOT closed FOR NO KEY UPDATE",
            )
            .bind(self.app)
            .bind(self.id)
            .execute(&mut *conn)
            .await?;
        }
        if let Some(period) = root.period_start {
            let changed = query(
                "UPDATE credit_budget b SET held=b.held-a.free FROM execution_allocation a
                 WHERE (b.application_id,b.tenant_id,b.period_start)=($1,$2,$3)
                   AND (a.application_id,a.root_id,a.node_id)=($1,$4,$4)
                   AND a.dimension='credit' AND b.held>=a.free",
            )
            .bind(self.app)
            .bind(scope.tenant_id)
            .bind(period)
            .bind(self.id)
            .execute(&mut *conn)
            .await?
            .rows_affected();
            if changed != 1 {
                return Err(StoreError::LedgerInvariant);
            }
        }
        if root.ledger_format == 1 {
            query(
                "UPDATE credit_reservation SET status='released',revision=revision+1,
                    visible_until=clock_timestamp()+credit_review_window()
             WHERE (application_id,run_id)=($1,$2) AND ledger_projection AND status='reserved'",
            )
            .bind(self.app)
            .bind(self.id)
            .execute(&mut *conn)
            .await?;
        }
        if root.ledger_format == 2 {
            query(
                "UPDATE team_job SET closed=true
                WHERE (application_id,execution_root_id,id)=($1,$2,$2) AND NOT closed",
            )
            .bind(self.app)
            .bind(self.id)
            .execute(&mut *conn)
            .await?;
        }
        self.return_free(conn, self.id).await?;
        Ok(Outcome::Applied(()))
    }
}
