mod accounting;
mod authority;
mod cancellation;
mod contention;
mod effects;
mod ledger;
mod parallel;
mod retries;
mod scheduling;

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use patina_contracts::{
    WorkflowId,
    v1::{
        FailureCode, RunFailure, RunResult, SubmitWorkflowRequest, Workflow, WorkflowFailureCode,
        WorkflowInvocationFailureCode, WorkflowStatus,
    },
};
use patina_store::{
    execution::{ClaimedRun, FinishState, Finished, finish_run},
    test_support::claim_run,
    test_support::workflow_gateway::Gateway,
    workflows::{advance_due_workflows, get_workflow, list_workflow_invocations},
};
use serde_json::{Value, json};
use sqlx::{query, query_as, query_scalar};

use super::{accept, accept_for, setup, submission, worker};
use crate::common::{Fixture, TestResult};

const INTERVAL: Duration = Duration::from_secs(1);

struct Scenario {
    fixture: Fixture,
    id: WorkflowId,
    now: DateTime<Utc>,
}

impl Scenario {
    async fn new(root: Value) -> TestResult<Self> {
        Self::configured(root, 2).await
    }

    async fn configured(root: Value, attempts: i32) -> TestResult<Self> {
        Self::with_parallelism(root, attempts, 1).await
    }
    async fn with_parallelism(root: Value, attempts: i32, parallel: i32) -> TestResult<Self> {
        Self::start(root, attempts, parallel, false).await
    }

    async fn start(root: Value, attempts: i32, parallel: i32, grant: bool) -> TestResult<Self> {
        let (fixture, _) = setup().await?;
        let mut wire = submission(&fixture);
        wire["input"] = json!(["one", "two", "three"]);
        wire["limits"] = json!({"maxInvocations":3,"maxAttempts":attempts,"maxParallel":parallel});
        wire["definition"]["definition"]["root"] = root;
        let agent = if matches!(
            wire["definition"]["definition"]["root"]["kind"].as_str(),
            Some("map" | "repeat")
        ) {
            &mut wire["definition"]["definition"]["root"]["body"]
        } else {
            &mut wire["definition"]["definition"]["root"]
        };
        agent["agent"] = json!({"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}});
        query("UPDATE application SET max_active_workflow_runs=3,max_active_runs=$2,max_active_runs_per_tenant=$2 WHERE id=$1")
            .bind(fixture.id.0).bind(parallel).execute(&fixture.pool).await?;
        let server;
        if grant || agent["gateway"] == true {
            server = Gateway::start().await?;
            super::super::enable_tools(&fixture).await?;
            super::super::register_gateway(&fixture, &server.url).await?;
            wire["gatewayScopeId"] = json!(uuid::Uuid::now_v7());
            wire["toolGateway"] = json!({"mode":"fenced-v1","token":"workflow-test-only-bearer","productFence":7,"grantGeneration":2,"catalogDigest":server.digest});
        }
        let request: SubmitWorkflowRequest = serde_json::from_value(wire)?;
        let id = accept(&fixture, &request).await?;
        Ok(Self {
            fixture,
            id,
            now: Utc::now() + TimeDelta::seconds(1),
        })
    }

    async fn advance(&self) -> TestResult<u64> {
        Ok(advance_due_workflows(
            &self.fixture.pool,
            Some(self.fixture.id),
            self.now,
            10,
            INTERVAL,
        )
        .await?)
    }

    async fn tick(&mut self) -> TestResult {
        assert_eq!(self.advance().await?, 1);
        self.now += TimeDelta::seconds(1);
        Ok(())
    }

    async fn claim(&self) -> TestResult<ClaimedRun> {
        let registration = worker(&self.fixture).await?;
        let run = claim_run(
            &self.fixture.pool,
            &registration,
            Some(self.fixture.id),
            60_000,
            120_000,
        )
        .await?;
        registration.expire(&self.fixture.pool).await?;
        run.ok_or_else(|| "expected a workflow run".into())
    }

    async fn finish(&self, run: &ClaimedRun, outcome: Finished) -> TestResult {
        assert_eq!(
            finish_run(&self.fixture.pool, run.fence, outcome).await?,
            FinishState::Finished
        );
        Ok(())
    }

    async fn snapshot(&self) -> TestResult<Workflow> {
        get_workflow(&self.fixture.pool, self.fixture.scope("tenant"), self.id)
            .await?
            .ok_or_else(|| "missing workflow".into())
    }

    async fn terminal(&self, runs: i64) -> TestResult<Workflow> {
        let workflow = self.snapshot().await?;
        let (cleared, count, events): (bool, i64, i64) = query_as(
            "SELECT due_at IS NULL AND finished_at IS NOT NULL AND gateway_fenced_token IS NULL
                 AND gateway_token_digest IS NULL,
                (SELECT count(*) FROM run WHERE application_id = $1 AND workflow_id = $2),
                (SELECT count(*) FROM workflow_event WHERE application_id = $1 AND workflow_id = $2)
             FROM workflow WHERE application_id = $1 AND id = $2",
        )
        .bind(self.fixture.id.0)
        .bind(self.id.0)
        .fetch_one(&self.fixture.pool)
        .await?;
        assert!(cleared);
        assert_eq!(count, runs);
        assert_eq!(u64::try_from(events)?, workflow.last_event_seq);
        assert_eq!(self.advance().await?, 0);
        Ok(workflow)
    }

    async fn cancel(&self) -> TestResult {
        query(
            "UPDATE workflow SET cancel_requested_at = now() WHERE application_id = $1 AND id = $2",
        )
        .bind(self.fixture.id.0)
        .bind(self.id.0)
        .execute(&self.fixture.pool)
        .await?;
        Ok(())
    }
}

fn agent() -> Value {
    json!({"kind":"agent","id":"review","prompt":["Read"],"outputSchema":{"type":"object"}})
}

fn answer(text: String) -> Finished {
    Finished::Succeeded(RunResult::Text {
        text,
        citations: vec![],
    })
}

fn timeout() -> Finished {
    Finished::Failed(RunFailure {
        code: FailureCode::ProviderTimeout,
        message: "timeout".into(),
        reason: None,
    })
}

async fn gateway_operation(
    fixture: &Fixture,
    run: &ClaimedRun,
    effect: &str,
) -> TestResult<uuid::Uuid> {
    Ok(query_scalar(
        "WITH input AS (
             INSERT INTO run_input (application_id,run_id,id,tool_call_id,wait_generation,origin_attempt_id,
                 origin_fence,source,kind,round,request_key,sealed_request,request_digest,expires_at)
             SELECT $1,$2,uuidv7(),uuidv7(),uuidv7(),a.id,$3,'gateway','approval',1,'fixture','v1.fixture',$4,
                    now() + interval '1 minute' FROM attempt a JOIN run r ON r.id=a.run_id
             WHERE (r.application_id,a.run_id,a.fence)=($1,$2,$3)
             RETURNING id,tool_call_id
         ) INSERT INTO gateway_operation (application_id,run_id,fence,invocation_key,effect,state,
              input_id,consent_digest,tool_call_id,registration_generation,grant_generation,tool_name,arguments_sha256)
         SELECT $1,$2,$3,uuidv7(),$5,CASE WHEN $5 = 'write' THEN 'succeeded' ELSE 'sent' END,
                id,$4,tool_call_id,1,1,'fixture',$4 FROM input RETURNING id",
    )
    .bind(fixture.id.0)
    .bind(run.fence.run_id.0)
    .bind(run.fence.fence)
    .bind([0_u8; 32].as_slice())
    .bind(effect)
    .fetch_one(&fixture.pool)
    .await?)
}

async fn refuse_write(scenario: &Scenario, run: &ClaimedRun, decision: &str) -> TestResult {
    query("WITH refused AS (
               UPDATE run_input SET resolution=$3, state=CASE WHEN $3='expired' THEN 'expired' ELSE 'answered' END,
                   sealed_answer=CASE WHEN $3='decline' THEN 'v1.fixture' END,
                   answer_digest=CASE WHEN $3='decline' THEN request_digest END
               WHERE application_id=$1 AND run_id=$2 RETURNING id)
            UPDATE gateway_operation SET state='failed' FROM refused WHERE application_id=$1 AND run_id=$2 AND input_id=refused.id")
        .bind(scenario.fixture.id.0).bind(run.fence.run_id.0).bind(decision).execute(&scenario.fixture.pool).await?;
    Ok(())
}

async fn assert_uncertain(scenario: &Scenario, runs: i64) -> TestResult {
    assert!(
        matches!(scenario.terminal(runs).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::InvocationFailed)
    );
    let fixture = &scenario.fixture;
    let invocations =
        list_workflow_invocations(&fixture.pool, fixture.scope("tenant"), scenario.id, 0, 10)
            .await?
            .ok_or("missing invocation")?;
    assert!(matches!(
        invocations.invocations[0]
            .failure
            .as_ref()
            .map(|failure| &failure.code),
        Some(WorkflowInvocationFailureCode::ToolOutcomeUncertain)
    ));
    Ok(())
}

async fn expire_attempt(scenario: &Scenario, run: &ClaimedRun) -> TestResult<String> {
    let fixture = &scenario.fixture;
    query(
        "UPDATE run SET lease_expires_at=clock_timestamp() - interval '1 second'
           WHERE (application_id,id,fence)=($1,$2,$3)",
    )
    .bind(fixture.id.0)
    .bind(run.fence.run_id.0)
    .bind(run.fence.fence)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        patina_store::execution::recover_expired_runs(&fixture.pool, Some(fixture.id)).await?,
        1
    );
    Ok(
        query_scalar("SELECT status::text FROM run WHERE (application_id,id)=($1,$2)")
            .bind(fixture.id.0)
            .bind(run.fence.run_id.0)
            .fetch_one(&fixture.pool)
            .await?,
    )
}

// Model an older driver that already scheduled a retry despite a write on a prior attempt.
async fn prior_mcp_write(scenario: &Scenario, run: &ClaimedRun, state: &str) -> TestResult {
    query(
        "INSERT INTO gateway_operation(application_id,run_id,fence,invocation_key,effect,state,
             server_id,connection_id,tool_call_id,tool_name,arguments_sha256,consent_digest)
           VALUES($1,$2,$3,uuidv7(),'write',$4,uuidv7(),uuidv7(),uuidv7(),'save',$5,$5)",
    )
    .bind(scenario.fixture.id.0)
    .bind(run.fence.run_id.0)
    .bind(run.fence.fence)
    .bind(state)
    .bind([0_u8; 32].as_slice())
    .execute(&scenario.fixture.pool)
    .await?;
    Ok(())
}
