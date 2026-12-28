mod application;
mod cancellation;
mod charging;
mod payoff;
mod pricing;
mod resume;

use super::*;
use patina_contracts::{
    RunId,
    admin::ModelCallUsage,
    v1::{LimitReason, ResumeRunRequest},
};
use patina_store::{
    costs::{Completion, WebSearchUsage},
    execution::RunFence,
    ledger::{Reader, provider::*, resource_snapshot},
    limit_waits::{Resume, park, resume},
    mcp_tasks::Parked,
    test_support::provider::{request, send},
};

impl Tree {
    fn lead_run(&self) -> RunFence {
        let SpawnParent::Run(run) = self.parent else {
            panic!("expected run")
        };
        run
    }

    async fn member_run(&self) -> TestResult<RunFence> {
        assert!(matches!(
            self.submit(self.parent, &[self.request(0)]).await?,
            Outcome::Applied(_)
        ));
        let SpawnParent::Run(run) = Self::claim(&self.f).await? else {
            return Err("missing member".into());
        };
        Ok(run)
    }

    async fn send(&self, run: RunFence, input: Request<'_>) -> TestResult<Receipt> {
        send(&self.f.pool, run, input).await
    }

    async fn observe(
        &self,
        receipt: Receipt,
        tokens: Option<i64>,
    ) -> TestResult<Outcome<Settlement>> {
        let usage = ModelCallUsage {
            input_tokens: tokens,
            output_tokens: Some(1),
            ..Default::default()
        };
        Ok(settle(
            &self.f.pool,
            receipt,
            Observation::Usage {
                usage: &usage,
                search: WebSearchUsage::default(),
                estimated_output: None,
                completion: Completion::default(),
                response: Some(b"response"),
            },
        )
        .await?)
    }

    async fn top_up(&self, key: &str, amount: i32) -> TestResult<Resume> {
        Ok(resume(
            &self.f.pool,
            self.f.scope("tenant"),
            RunId(self.id),
            key,
            usd(amount),
        )
        .await?)
    }
}

fn usd(amount: i32) -> ResumeRunRequest {
    ResumeRunRequest {
        extra_usd: Some(f64::from(amount)),
        extra_model_calls: None,
    }
}
