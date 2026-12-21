//! The caller holds the execution root throughout the check and debit.
use super::{Amounts, Dimension, Guard, Node, Root, StoreError};
use sqlx::{FromRow, PgConnection, query, query_as, query_scalar};
use uuid::Uuid;

#[derive(Clone, Copy)]
pub(super) enum Demand {
    Admission,
    Replacement(Uuid),
    WorkflowExpansion,
}

#[derive(Debug, FromRow)]
pub struct CounterCapacity {
    pub node_id: Uuid,
    pub dimension: Dimension,
    pub ceiling: i64,
    pub consumed: i64,
    pub reserved: i64,
    pub available: i64,
}

impl Root {
    pub(super) async fn capacity(
        self,
        conn: &mut PgConnection,
        path: &[Node],
        replacing: Option<Uuid>,
    ) -> Result<Vec<CounterCapacity>, StoreError> {
        let ids: Vec<_> = path.iter().map(|n| n.id).collect();
        self.capacity_for_ids(conn, &ids, replacing).await
    }

    pub(super) async fn capacity_for_ids(
        self,
        conn: &mut PgConnection,
        ids: &[Uuid],
        replacing: Option<Uuid>,
    ) -> Result<Vec<CounterCapacity>, StoreError> {
        let owner = ids.first().ok_or(StoreError::LedgerInvariant)?;
        Ok(query_as(
            "WITH held AS (
                SELECT n.id,sum(r.tasks) AS descendants,
                       sum(r.tasks) FILTER (WHERE n.id=r.lineage[1]) AS children
                FROM execution_plan_reservation r CROSS JOIN LATERAL unnest(r.lineage) n(id)
                WHERE (r.application_id,r.root_id)=($1,$2) AND r.plan_id IS DISTINCT FROM $4
                  AND n.id=ANY($3)
                GROUP BY n.id
             ), balances AS (
                SELECT c.node_id,c.dimension,c.ceiling,c.consumed,
                       coalesce(CASE c.dimension WHEN 'children' THEN h.children
                                 WHEN 'descendants' THEN h.descendants END,0) AS reserved
                FROM execution_counter c LEFT JOIN held h ON h.id=c.node_id
                WHERE (c.application_id,c.root_id)=($1,$2) AND c.node_id=ANY($3)
                  AND (c.dimension<>'children' OR c.node_id=$5)
             )
             SELECT *,ceiling-consumed-reserved AS available FROM balances ORDER BY node_id,dimension",
        ).bind(self.app).bind(self.id).bind(ids).bind(replacing).bind(owner)
          .fetch_all(conn).await?)
    }

    pub(super) async fn credit_revoked(
        self,
        conn: &mut PgConnection,
        tenant: &str,
    ) -> Result<bool, StoreError> {
        Ok(query_scalar(
            "SELECT revoked FROM credit_allocation WHERE (application_id,tenant_id)=($1,$2)
             ORDER BY revision DESC LIMIT 1 FOR SHARE",
        )
        .bind(self.app)
        .bind(tenant)
        .fetch_one(conn)
        .await?)
    }

    pub(super) async fn authorize_plan_call(
        self,
        conn: &mut PgConnection,
        node: Uuid,
    ) -> Result<Option<Dimension>, StoreError> {
        // Consume at most one paired attempt/turn for this node. A failed
        // authorization rolls it back along with the ordinary debits.
        query(
            "DELETE FROM execution_plan_call
                   WHERE (application_id,root_id,node_id)=($1,$2,$3) AND (plan_id,stage_id)=(
                       SELECT plan_id,stage_id FROM execution_plan_call
                       WHERE (application_id,root_id,node_id)=($1,$2,$3)
                       ORDER BY plan_id,stage_id LIMIT 1)",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(node)
        .execute(&mut *conn)
        .await?;
        self.model_limit(conn, None, 1).await
    }

    pub(super) async fn model_limit(
        self,
        conn: &mut PgConnection,
        replacing: Option<Uuid>,
        required: i64,
    ) -> Result<Option<Dimension>, StoreError> {
        Ok(query_scalar(
            "SELECT dimension::text FROM execution_allocation
             WHERE (application_id,root_id,node_id)=($1,$2,$2) AND mode='finite'
               AND dimension IN ('model_attempts','model_turns')
               AND free-plan_model_reserved($1,$2,$3)<$4
             ORDER BY dimension LIMIT 1",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(replacing)
        .bind(required)
        .fetch_optional(conn)
        .await?)
    }
}

impl Guard {
    pub(super) async fn check_counters(
        &self,
        conn: &mut PgConnection,
        totals: &Amounts,
        demand: Demand,
    ) -> Result<Option<Dimension>, StoreError> {
        let replacing = match demand {
            Demand::Replacement(id) => Some(id),
            Demand::Admission | Demand::WorkflowExpansion => None,
        };
        let balances = self.root.capacity(conn, &self.path, replacing).await?;
        for (&dimension, &total) in totals {
            let mut seen = 0;
            for c in balances.iter().filter(|c| c.dimension == dimension) {
                // A future workflow node inherits its parent's ceiling, but
                // admissions against the parent's own balance include holds.
                let available = if matches!(demand, Demand::WorkflowExpansion)
                    && dimension == Dimension::Children
                {
                    c.ceiling
                } else {
                    c.available
                };
                if available < total {
                    return Ok(Some(dimension));
                }
                seen += 1;
            }
            if seen != self.counter_nodes(dimension).len() {
                return Ok(Some(dimension));
            }
        }
        Ok(None)
    }

    fn counter_nodes(&self, dimension: Dimension) -> &[Node] {
        if dimension == Dimension::Children {
            &self.path[..1]
        } else {
            &self.path
        }
    }

    pub(super) async fn consume_counters(
        &self,
        conn: &mut PgConnection,
        totals: &Amounts,
    ) -> Result<Option<Dimension>, StoreError> {
        if let Some(limit) = self.check_counters(conn, totals, Demand::Admission).await? {
            return Ok(Some(limit));
        }
        for (&dimension, &total) in totals {
            let nodes: Vec<_> = self.counter_nodes(dimension).iter().map(|n| n.id).collect();
            let changed = query(
                "UPDATE execution_counter SET consumed=consumed+$5
                 WHERE (application_id,root_id,dimension)=($1,$2,$3::text) AND node_id=ANY($4)
                   AND ceiling-consumed >= $5",
            )
            .bind(self.root.app)
            .bind(self.root.id)
            .bind(dimension)
            .bind(&nodes)
            .bind(total)
            .execute(&mut *conn)
            .await?
            .rows_affected();
            if changed != nodes.len() as u64 {
                return Err(StoreError::LedgerInvariant);
            }
        }
        Ok(None)
    }

    pub(crate) async fn close_answer_plan(
        &self,
        conn: &mut PgConnection,
    ) -> Result<(), StoreError> {
        // An owner may also hold its first call as a task of a different plan.
        query(
            "WITH closed AS (
                 UPDATE execution_plan SET state='closed',closed_at=clock_timestamp()
                 WHERE (application_id,root_id,owner_node_id)=($1,$2,$3) AND state='open'
             ) DELETE FROM execution_plan_call WHERE (application_id,root_id,node_id)=($1,$2,$3)",
        )
        .bind(self.root.app)
        .bind(self.root.id)
        .bind(self.node().id)
        .execute(conn)
        .await?;
        Ok(())
    }
}
