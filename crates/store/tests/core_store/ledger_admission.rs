use patina_contracts::{RunId, SessionId};
use patina_store::{
    ledger::{
        Amounts,
        Dimension::{self, ModelAttempts},
        Limits, Outcome, Release, close_root, release_child,
    },
    sessions::ActorScope,
};
use sqlx::{query, query_as, query_scalar};
use tokio::sync::Barrier;
use uuid::Uuid;

use crate::common::{Fixture, TestResult};

async fn conserved(f: &Fixture, root: Uuid) -> TestResult {
    let valid: bool = query_scalar(
        "SELECT bool_and(a.granted<=a.ceiling AND a.granted=a.returned::numeric+a.free+a.allocated_below+a.pending+a.consumed
             AND a.allocated_below=coalesce(children.unused,0)
             AND a.pending>=coalesce(children.pending,0) AND a.consumed>=coalesce(children.consumed,0))
         FROM execution_allocation a CROSS JOIN LATERAL (
             SELECT sum(c.free::numeric+c.allocated_below) AS unused,sum(c.pending) AS pending,sum(c.consumed) AS consumed
             FROM execution_node n JOIN execution_allocation c
               ON (c.application_id,c.root_id,c.node_id)=(n.application_id,n.root_id,n.id)
             WHERE (n.application_id,n.root_id,n.parent_id,c.dimension)=($1,$2,a.node_id,a.dimension)
         ) children WHERE (a.application_id,a.root_id)=($1,$2)")
        .bind(f.id.0).bind(root).fetch_one(&f.pool).await?;
    assert!(valid);
    Ok(())
}

async fn balance(
    f: &Fixture,
    root: Uuid,
    node: Uuid,
    dimension: Dimension,
) -> TestResult<(i64, i64, i64, i64)> {
    Ok(query_as(
        "SELECT free,allocated_below,consumed,returned FROM execution_allocation
                 WHERE (application_id,root_id,node_id,dimension)=($1,$2,$3,$4::text)",
    )
    .bind(f.id.0)
    .bind(root)
    .bind(node)
    .bind(dimension)
    .fetch_one(&f.pool)
    .await?)
}

async fn release(
    f: &Fixture,
    root: Uuid,
    node: Uuid,
    reason: Release<'_>,
) -> TestResult<Outcome<()>> {
    let mut tx = f.pool.begin().await?;
    let result = release_child(&mut tx, f.scope("tenant"), root, node, reason).await?;
    tx.commit().await?;
    conserved(f, root).await?;
    Ok(result)
}

async fn close(f: &Fixture, root: Uuid) -> TestResult<Outcome<()>> {
    let mut tx = f.pool.begin().await?;
    let result = close_root(&mut tx, f.scope("tenant"), root).await?;
    tx.commit().await?;
    conserved(f, root).await?;
    Ok(result)
}

#[path = "ledger_provider.rs"]
mod provider;

#[path = "ledger_clock.rs"]
mod clock;
