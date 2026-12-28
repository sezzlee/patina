//! Provider fixtures for tests that exercise the worker's ledger path.
use patina_contracts::admin::ModelCallUsage;
use sqlx::PgPool;

use crate::{
    accounting::costs::{Completion, Purpose, WebSearchUsage},
    ledger::{
        Outcome,
        provider::{self, Checkpoint, Decision, Observation, Receipt, Request, Settlement},
    },
    run::fence::RunFence,
};

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

/// Build a distinct generation for each step of a fixture run.
#[must_use]
pub fn request(run: RunFence, step: i64) -> Request<'static> {
    Request {
        generation: Purpose::Main.generation(run, step, ""),
        delegation: None,
        model: "fixture",
        subscription: false,
        recovery_input: Some(1),
        checkpoint: b"request",
        context_remaining: None,
    }
}

/// Checkpoint while the fence is live so tests can change it before authorization.
pub async fn pending(
    pool: &PgPool,
    run: RunFence,
    input: Request<'_>,
) -> TestResult<Box<Decision>> {
    let Outcome::Applied(Checkpoint::Pending(d)) = provider::checkpoint(pool, run, input).await?
    else {
        return Err("checkpoint refused".into());
    };
    Ok(d)
}

/// Authorize and dispatch a fresh attempt without contacting a provider.
///
/// # Panics
/// Panics if the ledger refuses or replays dispatch of the new receipt.
pub async fn send(pool: &PgPool, run: RunFence, input: Request<'_>) -> TestResult<Receipt> {
    let d = pending(pool, run, input).await?;
    let Outcome::Applied(receipt) = provider::authorize(pool, &d).await? else {
        return Err("authorization refused".into());
    };
    assert_eq!(
        provider::dispatch(pool, run, receipt).await?,
        Outcome::Applied(())
    );
    Ok(receipt)
}

/// Settle an exact token measurement without a search charge.
pub async fn measure(
    pool: &PgPool,
    receipt: Receipt,
    usage: &ModelCallUsage,
) -> TestResult<Outcome<Settlement>> {
    Ok(provider::settle_for_worker(
        pool,
        receipt,
        Observation::Usage {
            usage,
            search: WebSearchUsage::default(),
            estimated_output: None,
            completion: Completion::default(),
            response: None,
        },
    )
    .await?)
}
