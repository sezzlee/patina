mod authority;
mod clock;
mod fences;
mod provider;

use super::{RunFence, running};
use crate::common::{Fixture, TestResult};
use patina_contracts::{RunId, admin::ModelCallUsage, v1::RunResult};
use patina_store::{
    costs::{Completion, Purpose, WebSearchUsage},
    execution::{self, BoxMutationEvent, FinishState, Finished, LeaseState},
    ledger::{
        self,
        Dimension::{self, ModelAttempts, ModelTurns},
        Outcome, close_root,
        provider::*,
    },
    sessions::ActorScope,
};
use sqlx::{query, query_as, query_scalar};
use tokio::sync::Barrier;
use uuid::Uuid;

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

async fn close(f: &Fixture, root: Uuid) -> TestResult<Outcome<()>> {
    let mut tx = f.pool.begin().await?;
    let result = close_root(&mut tx, f.scope("tenant"), root).await?;
    tx.commit().await?;
    conserved(f, root).await?;
    Ok(result)
}

fn request(run: RunFence) -> Request<'static> {
    Request {
        generation: Purpose::Main.generation(run, 1, ""),
        delegation: None,
        model: "fixture",
        subscription: false,
        recovery_input: Some(10),
        checkpoint: b"recorded request",
        context_remaining: Some(2000),
    }
}

async fn pending(f: &Fixture, run: RunFence, request: Request<'_>) -> TestResult<Decision> {
    let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(&f.pool, run, request).await? else {
        return Err("checkpoint refused".into());
    };
    Ok(*d)
}

async fn start(f: &Fixture, run: RunFence, request: Request<'_>) -> TestResult<Receipt> {
    let d = pending(f, run, request).await?;
    let Outcome::Applied(receipt) = authorize(&f.pool, &d).await? else {
        return Err("authorization refused".into());
    };
    assert_eq!(dispatch(&f.pool, run, receipt).await?, Outcome::Applied(()));
    conserved(f, run.run_id.0).await?;
    Ok(receipt)
}

async fn complete(f: &Fixture, receipt: Receipt, tokens: i64) -> TestResult<Outcome<Settlement>> {
    let usage = ModelCallUsage {
        input_tokens: Some(tokens),
        output_tokens: Some(1),
        ..Default::default()
    };
    Ok(settle(
        &f.pool,
        receipt,
        Observation::Usage {
            usage: &usage,
            search: WebSearchUsage::default(),
            estimated_output: None,
            completion: Completion::default(),
            response: Some(b"answer"),
        },
    )
    .await?)
}

fn success() -> Finished {
    Finished::Succeeded(RunResult::Text {
        text: "done".into(),
        citations: Vec::new(),
    })
}

async fn blocker(f: &Fixture, root: Uuid) -> TestResult<sqlx::Transaction<'_, sqlx::Postgres>> {
    let mut tx = f.pool.begin().await?;
    query("SELECT id FROM execution_root WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
        .bind(f.id.0)
        .bind(root)
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

async fn wait_for_lock(tx: &mut sqlx::PgConnection) -> TestResult {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM pg_locks
             WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())
               AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
        )
        .fetch_one(&mut *tx)
        .await?
        {
            tokio::task::yield_now().await;
        }
        Ok::<_, sqlx::Error>(())
    })
    .await??;
    Ok(())
}
