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
    execution::{ClaimedRun, FinishState, Finished, claim_run, finish_run},
    workflows::{advance_due_workflows, get_workflow, list_workflow_invocations},
};
use serde_json::{Value, json};
use sqlx::{query, query_as, query_scalar};

use super::{accept, accept_for, legacy_setup, setup, submission, worker};
use crate::common::{Fixture, TestResult};

const INTERVAL: Duration = Duration::from_secs(1);

#[path = "workflow_accounting.rs"]
mod accounting;
#[path = "workflow_parallel.rs"]
mod parallel;

struct Scenario {
    fixture: Fixture,
    id: WorkflowId,
    now: DateTime<Utc>,
}

impl Scenario {
    async fn new(root: Value) -> TestResult<Self> {
        Self::configured(root, None, 2).await
    }

    async fn configured(root: Value, limit: Option<i64>, attempts: i32) -> TestResult<Self> {
        Self::with_policy(root, limit, attempts, limit.is_some()).await
    }

    async fn legacy(root: Value) -> TestResult<Self> {
        Self::with_policy(root, None, 2, true).await
    }

    async fn with_policy(
        root: Value,
        limit: Option<i64>,
        attempts: i32,
        legacy: bool,
    ) -> TestResult<Self> {
        Self::with_parallelism(root, limit, attempts, legacy, 1).await
    }

    async fn with_parallelism(
        root: Value,
        limit: Option<i64>,
        attempts: i32,
        legacy: bool,
        parallel: i32,
    ) -> TestResult<Self> {
        let (fixture, _) = if legacy {
            legacy_setup().await?
        } else {
            setup().await?
        };
        if let Some(limit) = limit {
            configure_credit(&fixture, limit).await?;
        }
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
        query("UPDATE application SET tool_gateway_name = 'fixture', tool_gateway_url = 'http://10.42.0.9/mcp',
                max_active_workflow_runs = 3, max_active_runs=$2, max_active_runs_per_tenant=$2 WHERE id = $1")
            .bind(fixture.id.0).bind(parallel).execute(&fixture.pool).await?;
        wire["toolGateway"] = json!({"mode":"fenced-v1","token":"workflow-test-only-bearer","productFence":7,"grantGeneration":2});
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

#[tokio::test]
async fn workflow_expiry_cascades_but_runs_keep_their_own_retention() -> TestResult {
    use patina_store::{
        retention::{delete_expired_runs, delete_pending_session_batch, purge_expired_run_events},
        workflows::delete_expired_workflows,
    };
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    scenario
        .finish(&scenario.claim().await?, answer("{}".into()))
        .await?;
    scenario.tick().await?;
    scenario.terminal(1).await?;
    let fixture = &scenario.fixture;
    let pool = &fixture.pool;
    let app = Some(fixture.id);
    assert_eq!(delete_expired_workflows(pool, app, 1).await?, 0);
    query("UPDATE workflow SET finished_at = now() - interval '100 years' WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0).bind(scenario.id.0).execute(pool).await?;
    let (other, _) = setup().await?;
    assert_eq!(delete_expired_workflows(pool, Some(other.id), 1).await?, 0);
    assert_eq!(delete_expired_workflows(pool, app, 1).await?, 1);
    let counts: (i64, i64, i64) = query_as(
        "SELECT
        (SELECT count(*) FROM workflow_event WHERE application_id=$1 AND workflow_id=$2),
        (SELECT count(*) FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2),
        (SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=$2)",
    )
    .bind(fixture.id.0)
    .bind(scenario.id.0)
    .fetch_one(pool)
    .await?;
    assert_eq!(counts, (0, 0, 1));
    assert!(!delete_pending_session_batch(pool, app, 1, 1).await?);
    assert_eq!(delete_expired_runs(pool, app, 1).await?, 0);
    query("UPDATE run SET finished_at = now() - interval '100 years' WHERE application_id = $1 AND workflow_id = $2")
        .bind(fixture.id.0).bind(scenario.id.0).execute(pool).await?;
    assert_eq!(purge_expired_run_events(pool, app, 1).await?, 1);
    assert_eq!(delete_expired_runs(pool, app, 1).await?, 1);
    assert!(delete_pending_session_batch(pool, app, 1, 1).await?);
    Ok(())
}

async fn configure_credit(fixture: &Fixture, limit: i64) -> TestResult {
    fixture.pin_legacy().await?;
    query("UPDATE application SET workflow_credit_limit=$2 WHERE id=$1")
        .bind(fixture.id.0)
        .bind(limit)
        .execute(&fixture.pool)
        .await?;
    query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
        VALUES ($1,'tenant',1,100,20,1,1,0,false)").bind(fixture.id.0).execute(&fixture.pool).await?;
    Ok(())
}

async fn balance(fixture: &Fixture) -> TestResult<(i64, i64)> {
    Ok(query_as("SELECT held,committed FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant' AND period_start=credit_period_start()")
        .bind(fixture.id.0).fetch_one(&fixture.pool).await?)
}

#[tokio::test]
async fn workflow_reservation_is_idempotent_and_rejection_does_not_consume_a_key() -> TestResult {
    use patina_store::workflows::{SubmitWorkflowOutcome as Submit, submit_workflow};
    let (fixture, request) = setup().await?;
    configure_credit(&fixture, 75).await?;
    let submit = |key| {
        submit_workflow(
            &fixture.pool,
            fixture.scope("tenant"),
            key,
            &request,
            Utc::now(),
        )
    };
    let (left, right) = tokio::try_join!(submit("first"), submit("second"))?;
    let (accepted, rejected) = match (left, right) {
        (Submit::Accepted(_), Submit::BudgetUnavailable) => ("first", "second"),
        (Submit::BudgetUnavailable, Submit::Accepted(_)) => ("second", "first"),
        _ => return Err("only one reservation should fit".into()),
    };
    assert!(matches!(submit(accepted).await?, Submit::Replayed(_)));
    assert_eq!(balance(&fixture).await?, (75, 0));
    query(
        "UPDATE workflow SET cancel_requested_at=now() WHERE application_id=$1 AND accepted_key=$2",
    )
    .bind(fixture.id.0)
    .bind(accepted)
    .execute(&fixture.pool)
    .await?;
    advance_due_workflows(
        &fixture.pool,
        Some(fixture.id),
        Utc::now() + TimeDelta::seconds(1),
        10,
        INTERVAL,
    )
    .await?;
    assert_eq!(balance(&fixture).await?, (0, 0));
    assert!(matches!(submit(rejected).await?, Submit::Accepted(_)));
    Ok(())
}

#[tokio::test]
async fn delegation_splits_root_credit_and_releases_only_the_unused_balance() -> TestResult {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::costs::{
        CallCreditEstimate, ModelCall, authorize_model_call,
        delegation::{self, Reservation},
        finish_model_call,
    };
    let mut scenario = Scenario::configured(agent(), Some(60), 2).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?.fence;
    let fixture = &scenario.fixture;
    let pool = &fixture.pool;
    let estimate = |tokens| CallCreditEstimate {
        input_tokens: tokens,
        output_tokens: 5,
        search_microusd: 0,
    };
    let usage = ModelCallUsage {
        input_tokens: Some(5),
        output_tokens: Some(5),
        ..Default::default()
    };
    let ModelCall::Started(first) =
        authorize_model_call(pool, run, "gpt-4.1", estimate(10)).await?
    else {
        return Err("parent call denied".into());
    };
    finish_model_call(pool, first, &usage).await?;
    let id = uuid::Uuid::now_v7();
    assert!(matches!(
        delegation::reserve(pool, run, id).await?,
        Reservation::Reserved(25)
    ));
    let root = || {
        query_scalar::<_, i64>("SELECT remaining FROM workflow_credit_reservation WHERE application_id=$1 AND workflow_id=$2")
        .bind(fixture.id.0).bind(scenario.id.0).fetch_one(pool)
    };
    assert_eq!(root().await?, 25);
    assert!(matches!(
        delegation::authorize(pool, run, id, "gpt-4.1", estimate(21)).await?,
        ModelCall::CreditExhausted(_)
    ));
    let ModelCall::Started(child) =
        delegation::authorize(pool, run, id, "gpt-4.1", estimate(15)).await?
    else {
        return Err("child call denied".into());
    };
    assert_eq!(delegation::remaining(pool, run, id).await?, Some(5));
    finish_model_call(pool, child, &usage).await?;
    assert_eq!(delegation::remaining(pool, run, id).await?, Some(15));
    assert_eq!(root().await?, 25);
    assert_eq!(delegation::release(pool, run, id).await?.0, 10);
    assert_eq!(delegation::remaining(pool, run, id).await?, None);
    assert_eq!(root().await?, 40);
    assert_eq!(balance(fixture).await?, (40, 20));
    assert!(matches!(
        delegation::authorize(pool, run, id, "gpt-4.1", estimate(1)).await?,
        ModelCall::CreditExhausted(_)
    ));
    Ok(())
}

#[tokio::test]
async fn late_usage_racing_workflow_success_cannot_spend_outside_the_reservation() -> TestResult {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::costs::{
        CallCreditEstimate, ModelCall, authorize_model_call, finish_model_call,
    };
    let mut scenario = Scenario::configured(agent(), Some(60), 2).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let fixture = &scenario.fixture;
    let ModelCall::Started(call) = authorize_model_call(
        &fixture.pool,
        run.fence,
        "gpt-4.1",
        CallCreditEstimate {
            input_tokens: 15,
            output_tokens: 20,
            search_microusd: 0,
        },
    )
    .await?
    else {
        return Err("expected an authorized call".into());
    };
    finish_model_call(&fixture.pool, call, &ModelCallUsage::default()).await?;
    scenario.finish(&run, answer("{}".into())).await?;
    assert_eq!(balance(fixture).await?, (25, 35));
    let usage = ModelCallUsage {
        input_tokens: Some(60),
        output_tokens: Some(20),
        ..Default::default()
    };
    let (closed, settled) = tokio::join!(
        scenario.advance(),
        finish_model_call(&fixture.pool, call, &usage),
    );
    assert_eq!(closed?, 1);
    settled?;
    assert!(matches!(
        scenario.terminal(1).await?.status,
        WorkflowStatus::Succeeded { .. }
    ));
    assert_eq!(balance(fixture).await?, (0, 60));
    Ok(())
}

#[tokio::test]
async fn workflow_charges_measured_and_uncertain_calls_and_refuses_an_unfunded_attempt()
-> TestResult {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::costs::{
        CallCreditEstimate, ModelCall, authorize_model_call, finish_model_call,
    };
    let mut scenario = Scenario::configured(
        json!({"kind":"map","id":"docs","maxItems":3,"items":{"kind":"input","path":[]},"body":agent()}),
        Some(60),
        2,
    ).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let fixture = &scenario.fixture;
    assert_eq!(balance(fixture).await?, (60, 0));
    let authorize = || {
        authorize_model_call(
            &fixture.pool,
            run.fence,
            "gpt-4.1",
            CallCreditEstimate {
                input_tokens: 15,
                output_tokens: 20,
                search_microusd: 0,
            },
        )
    };
    let ModelCall::Started(first) = authorize().await? else {
        return Err("expected first call".into());
    };
    finish_model_call(
        &fixture.pool,
        first,
        &ModelCallUsage {
            input_tokens: Some(5),
            output_tokens: Some(5),
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(balance(fixture).await?, (50, 10));
    let ModelCall::Started(uncertain) = authorize().await? else {
        return Err("expected second call".into());
    };
    finish_model_call(&fixture.pool, uncertain, &ModelCallUsage::default()).await?;
    assert!(matches!(authorize().await?, ModelCall::CreditExhausted(_)));
    scenario.finish(&run, answer("{}".into())).await?;
    assert_eq!(balance(fixture).await?, (15, 45));
    let (left, right) = tokio::try_join!(scenario.advance(), scenario.advance())?;
    assert_eq!(left + right, 1);
    let last = scenario.claim().await?;
    assert!(matches!(
        authorize_model_call(
            &fixture.pool,
            last.fence,
            "gpt-4.1",
            CallCreditEstimate {
                input_tokens: 1,
                output_tokens: 15,
                search_microusd: 0,
            }
        )
        .await?,
        ModelCall::CreditExhausted(_)
    ));
    let ModelCall::Started(final_call) = authorize_model_call(
        &fixture.pool,
        last.fence,
        "gpt-4.1",
        CallCreditEstimate {
            input_tokens: 5,
            output_tokens: 10,
            search_microusd: 0,
        },
    )
    .await?
    else {
        return Err("remaining allowance must be usable".into());
    };
    finish_model_call(
        &fixture.pool,
        final_call,
        &ModelCallUsage {
            input_tokens: Some(5),
            output_tokens: Some(10),
            ..Default::default()
        },
    )
    .await?;
    scenario.finish(&last, answer("{}".into())).await?;
    scenario.now += TimeDelta::seconds(1);
    scenario.advance().await?;
    let workflow = scenario.terminal(2).await?;
    assert!(
        matches!(workflow.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::BudgetExhausted)
    );
    assert_eq!(balance(fixture).await?, (0, 60));
    assert_eq!(
        anomalies(&scenario).await?,
        ["budget_burn_rate", "repeated_request", "repeated_request"]
    );
    Ok(())
}

async fn anomalies(scenario: &Scenario) -> TestResult<Vec<String>> {
    Ok(query_scalar("SELECT payload->>'kind' FROM workflow_event WHERE application_id=$1 AND workflow_id=$2 AND type='anomaly.detected' ORDER BY seq")
       .bind(scenario.fixture.id.0).bind(scenario.id.0).fetch_all(&scenario.fixture.pool).await?)
}

#[tokio::test]
async fn unchanged_rounds_and_retries_are_advisory_and_deduplicated() -> TestResult {
    let mut scenario = Scenario::configured(
        json!({"kind":"repeat","id":"fix","maxRounds":3,"body":agent(),"until":{"kind":"step","id":"review","path":["done"]}}),
        None,
        5,
    ).await?;
    scenario.tick().await?;
    for _ in 0..3 {
        scenario.finish(&scenario.claim().await?, timeout()).await?;
        scenario.tick().await?;
    }
    for _ in 0..3 {
        scenario
            .finish(
                &scenario.claim().await?,
                answer(json!({"done":false}).to_string()),
            )
            .await?;
        scenario.tick().await?;
    }
    assert!(matches!(
        scenario.terminal(6).await?.status,
        WorkflowStatus::Succeeded { .. }
    ));
    assert_eq!(
        anomalies(&scenario).await?,
        [
            "retry_storm",
            "repeated_request",
            "unchanged_round",
            "repeated_request"
        ]
    );
    Ok(())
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

#[tokio::test]
async fn restarted_driver_returns_one_ordered_table_without_repeating_documents() -> TestResult {
    let mut body = agent();
    body["prompt"] = json!([{"kind":"item","path":[]}]);
    let mut scenario = Scenario::new(json!({"kind":"map","id":"documents","maxItems":3,
        "items":{"kind":"input","path":[]},"body":body}))
    .await?;
    scenario.tick().await?;
    for (index, document) in ["one", "two", "three"].into_iter().enumerate() {
        let state = scenario.snapshot().await?;
        assert_eq!(state.invocations.running, 1);
        assert_eq!(state.invocations.succeeded, u64::try_from(index)?);
        let run = scenario.claim().await?;
        assert_eq!(run.input["text"], document);
        scenario.tick().await?;
        assert_eq!(
            scenario.snapshot().await?.last_event_seq,
            state.last_event_seq
        );
        scenario
            .finish(&run, answer(json!({"doc":document}).to_string()))
            .await?;
        scenario.tick().await?;
    }
    let workflow = scenario.terminal(3).await?;
    assert_eq!(workflow.invocations.succeeded, 3);
    assert_eq!(workflow.last_event_seq, 11);
    assert!(
        matches!(workflow.status, WorkflowStatus::Succeeded { result }
        if result == json!([{"doc":"one"},{"doc":"two"},{"doc":"three"}]))
    );
    Ok(())
}

#[tokio::test]
async fn invalid_output_retries_with_a_fresh_run_then_exhausts_attempts() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, answer("[]".into())).await?;
    scenario.tick().await?;
    let second = scenario.claim().await?;
    assert_ne!(first.fence.run_id, second.fence.run_id);
    assert_ne!(first.session_id, second.session_id);
    scenario.finish(&second, timeout()).await?;
    scenario.tick().await?;
    let workflow = scenario.terminal(2).await?;
    assert!(
        matches!(workflow.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::InvocationFailed)
    );
    let events = query_as::<_, (String, Option<String>)>(
        "SELECT type, payload->>'code' FROM workflow_event WHERE application_id = $1 AND workflow_id = $2 AND seq > 3 ORDER BY seq",
    ).bind(scenario.fixture.id.0).bind(scenario.id.0).fetch_all(&scenario.fixture.pool).await?;
    assert_eq!(
        events,
        [
            ("invocation.retrying".into(), Some("output_invalid".into())),
            ("invocation.started".into(), None),
            ("invocation.failed".into(), Some("provider_timeout".into())),
            ("workflow.failed".into(), None)
        ]
    );
    Ok(())
}

#[tokio::test]
async fn safe_timeout_and_independent_cancellation_retry_to_verbatim_success() -> TestResult {
    for outcome in [timeout(), Finished::Cancelled] {
        let mut scenario =
            Scenario::new(json!({"kind":"agent","id":"read","prompt":["Read"]})).await?;
        scenario.tick().await?;
        let first = scenario.claim().await?;
        scenario.finish(&first, outcome).await?;
        scenario.tick().await?;
        let retry = scenario.claim().await?;
        scenario.finish(&retry, answer("42".into())).await?;
        scenario.tick().await?;
        assert!(
            matches!(scenario.terminal(2).await?.status, WorkflowStatus::Succeeded { result } if result == "42")
        );
    }
    Ok(())
}

#[tokio::test]
async fn terminal_failure_honors_null_without_a_retry() -> TestResult {
    for code in [
        FailureCode::UnsupportedCapability,
        FailureCode::ModelCallLimitExceeded,
        FailureCode::AnomalyDetected,
    ] {
        let mut root = agent();
        root["onFailure"] = json!("null");
        let mut scenario = Scenario::new(root).await?;
        scenario.tick().await?;
        let run = scenario.claim().await?;
        scenario
            .finish(
                &run,
                Finished::Failed(RunFailure {
                    code,
                    message: "unsupported".into(),
                    reason: None,
                }),
            )
            .await?;
        scenario.tick().await?;
        assert!(matches!(
            scenario.terminal(1).await?.status,
            WorkflowStatus::Succeeded {
                result: Value::Null
            }
        ));
    }
    Ok(())
}

#[tokio::test]
async fn deadline_waits_for_claimed_child() -> TestResult {
    let mut scenario = Scenario::legacy(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    scenario.now += TimeDelta::hours(1);
    scenario.tick().await?;
    assert!(matches!(
        scenario.snapshot().await?.status,
        WorkflowStatus::Running {}
    ));
    scenario.now -= TimeDelta::seconds(1);
    assert_eq!(scenario.advance().await?, 0);
    scenario.now += TimeDelta::seconds(1);
    scenario.finish(&run, answer("{}".into())).await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(1).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::DeadlineExceeded)
    );
    Ok(())
}

#[tokio::test]
async fn rotation_drains_non_gateway_child_before_failure() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let fixture = &scenario.fixture;
    query("UPDATE application SET tool_gateway_name = 'replaced' WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    assert!(query_scalar::<_,bool>("SELECT gateway_fenced_token IS NULL AND gateway_token_digest IS NULL AND cancel_requested_at IS NOT NULL AND status = 'running' FROM workflow WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0).bind(scenario.id.0).fetch_one(&fixture.pool).await?);
    scenario.tick().await?;
    assert!(query_scalar::<_,bool>("SELECT cancel_requested_at IS NOT NULL AND gateway_fenced_token IS NULL FROM run WHERE application_id=$1 AND id=$2")
        .bind(scenario.fixture.id.0).bind(run.fence.run_id.0).fetch_one(&scenario.fixture.pool).await?);
    scenario.finish(&run, timeout()).await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(1).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::ToolGatewayUnavailable)
    );
    assert_eq!(query_scalar::<_,i64>("SELECT count(*) FROM workflow_event WHERE application_id=$1 AND workflow_id=$2 AND type IN ('workflow.failed','workflow.cancelled','workflow.succeeded')")
        .bind(scenario.fixture.id.0).bind(scenario.id.0).fetch_one(&scenario.fixture.pool).await?,1);
    Ok(())
}

#[tokio::test]
async fn locked_head_yields_to_another_application() -> TestResult {
    let first = Scenario::new(agent()).await?;
    let second = Scenario::new(agent()).await?;
    let now = Utc::now() - TimeDelta::days(10);
    for (scenario, due) in [
        (&first, now - TimeDelta::seconds(2)),
        (&second, now - TimeDelta::seconds(1)),
    ] {
        query("UPDATE workflow SET due_at=$3 WHERE application_id=$1 AND id=$2")
            .bind(scenario.fixture.id.0)
            .bind(scenario.id.0)
            .bind(due)
            .execute(&scenario.fixture.pool)
            .await?;
    }
    let mut busy = first.fixture.pool.begin().await?;
    query("SELECT id FROM workflow WHERE application_id=$1 AND id=$2 FOR SHARE")
        .bind(first.fixture.id.0)
        .bind(first.id.0)
        .execute(&mut *busy)
        .await?;
    assert_eq!(
        advance_due_workflows(&first.fixture.pool, None, now, 1, INTERVAL).await?,
        1
    );
    assert_eq!(second.snapshot().await?.invocations.running, 1);
    assert_eq!(first.snapshot().await?.invocations.running, 0);
    busy.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn maintenance_progresses_under_shared_application_lock() -> TestResult {
    let mut scenario = Scenario::legacy(json!({"kind":"map","id":"docs","maxItems":3,"items":{"kind":"input","path":[]},"body":agent()})).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    scenario.finish(&run, answer("{}".into())).await?;
    let lock = || async {
        let mut busy = scenario.fixture.pool.begin().await?;
        query("SELECT id FROM application WHERE id=$1 FOR SHARE")
            .bind(scenario.fixture.id.0)
            .execute(&mut *busy)
            .await?;
        Ok::<_, sqlx::Error>(busy)
    };
    let busy = lock().await?;
    tokio::time::timeout(crate::DB_TIMEOUT, scenario.advance()).await??;
    let counts = scenario.snapshot().await?.invocations;
    assert_eq!((counts.succeeded, counts.running), (1, 0));
    busy.rollback().await?;
    scenario.now += TimeDelta::seconds(1);
    assert_eq!(scenario.advance().await?, 1);
    let run = scenario.claim().await?;
    scenario.cancel().await?;
    scenario.now += TimeDelta::seconds(1);
    let busy = lock().await?;
    tokio::time::timeout(crate::DB_TIMEOUT, scenario.advance()).await??;
    assert!(
        query_scalar::<_, bool>(
            "SELECT cancel_requested_at IS NOT NULL FROM run WHERE application_id=$1 AND id=$2"
        )
        .bind(scenario.fixture.id.0)
        .bind(run.fence.run_id.0)
        .fetch_one(&scenario.fixture.pool)
        .await?
    );
    busy.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn busy_admission_and_workflow_rows_are_skipped_without_waiting() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    let mut busy = scenario.fixture.pool.begin().await?;
    query("SELECT id FROM application WHERE id = $1 FOR SHARE")
        .bind(scenario.fixture.id.0)
        .execute(&mut *busy)
        .await?;
    assert_eq!(
        tokio::time::timeout(crate::DB_TIMEOUT, scenario.advance()).await??,
        0
    );
    busy.rollback().await?;
    scenario.now += TimeDelta::seconds(1);
    let mut busy = scenario.fixture.pool.begin().await?;
    query("SELECT id FROM workflow WHERE application_id = $1 AND id = $2 FOR SHARE")
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .execute(&mut *busy)
        .await?;
    assert_eq!(
        tokio::time::timeout(crate::DB_TIMEOUT, scenario.advance()).await??,
        0
    );
    busy.rollback().await?;
    scenario.tick().await?;
    assert_eq!(scenario.snapshot().await?.invocations.running, 1);
    Ok(())
}

#[tokio::test]
async fn failed_workflow_tick_yields_the_next_batch() -> TestResult {
    let (fixture, request) = setup().await?;
    let broken = accept(&fixture, &request).await?;
    let ready = accept_for(&fixture, &request, "tenant", "ready").await?;
    let now = Utc::now() + TimeDelta::seconds(1);
    query("UPDATE workflow SET request = '{}', due_at = $3 WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(broken.0)
        .bind(now - TimeDelta::minutes(1))
        .execute(&fixture.pool)
        .await?;
    let poll = |time| advance_due_workflows(&fixture.pool, Some(fixture.id), time, 1, INTERVAL);
    assert!(matches!(
        poll(now).await,
        Err(patina_store::workflows::WorkflowStoreError::Query(
            sqlx::Error::ColumnDecode { .. }
        ))
    ));
    assert_eq!(poll(now + TimeDelta::seconds(1)).await?, 1);
    let owner: uuid::Uuid = query_scalar("SELECT workflow_id FROM run WHERE application_id = $1")
        .bind(fixture.id.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(owner, ready.0);
    assert!(poll(now + TimeDelta::seconds(1)).await.is_err());
    Ok(())
}

#[tokio::test]
async fn capacity_wait_and_concurrent_drivers_consume_only_one_attempt() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    let capacity = |slots: i32| {
        query("UPDATE application SET max_active_workflow_runs = $2 WHERE id = $1")
            .bind(scenario.fixture.id.0)
            .bind(slots)
            .execute(&scenario.fixture.pool)
    };
    capacity(0).await?;
    assert_eq!(scenario.advance().await?, 1);
    assert_eq!(scenario.advance().await?, 0);
    assert_eq!(scenario.snapshot().await?.invocations.pending, 1);
    capacity(3).await?;
    scenario.now += TimeDelta::seconds(1);
    let (left, right) = tokio::try_join!(scenario.advance(), scenario.advance())?;
    assert_eq!(left + right, 1);
    let (attempts, runs): (i32, i64) = query_as(
        "SELECT attempts,
         (SELECT count(*) FROM run WHERE application_id = $1 AND workflow_id = $2)
         FROM workflow_invocation WHERE application_id = $1 AND workflow_id = $2",
    )
    .bind(scenario.fixture.id.0)
    .bind(scenario.id.0)
    .fetch_one(&scenario.fixture.pool)
    .await?;
    assert_eq!((attempts, runs), (1, 1));
    Ok(())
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

#[tokio::test]
async fn workflow_retries_a_write_that_never_received_approval() -> TestResult {
    for decision in ["decline", "expired"] {
        let mut scenario = Scenario::new(agent()).await?;
        scenario.tick().await?;
        let run = scenario.claim().await?;
        gateway_operation(&scenario.fixture, &run, "write").await?;
        refuse_write(&scenario, &run, decision).await?;
        scenario.finish(&run, timeout()).await?;
        scenario.tick().await?;
        assert_ne!(scenario.claim().await?.fence.run_id, run.fence.run_id);
    }
    Ok(())
}

#[tokio::test]
async fn settled_workflow_write_preserves_valid_success() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &run, "write").await?;
    let output = json!({"saved":true});
    scenario.finish(&run, answer(output.to_string())).await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(1).await?.status, WorkflowStatus::Succeeded { result } if result == output)
    );
    Ok(())
}

#[tokio::test]
async fn lost_read_response_remains_safe_to_retry() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &run, "read").await?;
    scenario.finish(&run, timeout()).await?;
    scenario.tick().await?;
    let retry = scenario.claim().await?;
    scenario.finish(&retry, answer("{}".into())).await?;
    scenario.tick().await?;
    assert!(matches!(
        scenario.terminal(2).await?.status,
        WorkflowStatus::Succeeded { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn uncertain_effect_overrides_retry_and_null_fallback() -> TestResult {
    for (effect, outcome) in [
        (Some("write"), timeout()),
        (Some("write"), answer("[]".into())),
        (None, Finished::NeedsAttention),
    ] {
        let mut root = agent();
        root["onFailure"] = json!("null");
        let mut scenario = Scenario::new(root).await?;
        scenario.tick().await?;
        let run = scenario.claim().await?;
        if let Some(effect) = effect {
            gateway_operation(&scenario.fixture, &run, effect).await?;
        }
        scenario.finish(&run, outcome).await?;
        scenario.tick().await?;
        assert_uncertain(&scenario, 1).await?;
    }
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

#[tokio::test]
async fn gateway_operation_inherits_the_workflow_root_and_null_stays_run_scoped() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let f = &scenario.fixture;
    let operation = gateway_operation(f, &run, "write").await?;
    crate::gateway::assert_operation_root(f, operation, scenario.id.0).await?;

    query(
        "UPDATE gateway_operation SET execution_root_id=NULL WHERE (application_id,run_id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(run.fence.run_id.0)
    .execute(&f.pool)
    .await?;
    assert_eq!(expire_attempt(&scenario, &run).await?, "queued");
    let resumed = scenario.claim().await?;
    assert_eq!(resumed.fence.run_id, run.fence.run_id);
    scenario.finish(&resumed, timeout()).await?;
    scenario.tick().await?;
    assert_uncertain(&scenario, 1).await
}

#[tokio::test]
async fn workflow_write_lookup_is_scoped_to_the_owning_application() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &run, "write").await?;
    let other = Fixture::new(1, None).await?;
    let visible: (bool, bool) = query_as(
        "SELECT workflow_step_has_write($1,$3,$3,1,1), workflow_step_has_write($2,$3,$3,1,1)",
    )
    .bind(scenario.fixture.id.0)
    .bind(other.id.0)
    .bind(scenario.id.0)
    .fetch_one(&scenario.fixture.pool)
    .await?;
    assert_eq!(visible, (true, false));
    Ok(())
}

#[tokio::test]
async fn workflow_read_retries_despite_a_sibling_write_under_the_same_root() -> TestResult {
    let mut scenario = Scenario::new(json!({"kind":"map","id":"documents","maxItems":3,
        "items":{"kind":"input","path":[]},"body":agent()}))
    .await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &first, "write").await?;
    scenario.finish(&first, answer("{}".into())).await?;
    scenario.tick().await?;
    let second = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &second, "read").await?;
    assert_eq!(expire_attempt(&scenario, &second).await?, "queued");
    let resumed = scenario.claim().await?;
    assert_eq!(resumed.fence.run_id, second.fence.run_id);
    scenario.finish(&resumed, timeout()).await?;
    scenario.tick().await?;
    let retry = scenario.claim().await?;
    assert_ne!(retry.fence.run_id, second.fence.run_id);
    scenario.finish(&retry, answer("{}".into())).await?;
    scenario.tick().await?;
    scenario
        .finish(&scenario.claim().await?, answer("{}".into()))
        .await?;
    scenario.tick().await?;
    assert!(matches!(
        scenario.terminal(4).await?.status,
        WorkflowStatus::Succeeded { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn workflow_recovery_stops_after_a_completed_gateway_write() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &run, "write").await?;
    assert_eq!(expire_attempt(&scenario, &run).await?, "needs_attention");
    scenario.tick().await?;
    assert_uncertain(&scenario, 1).await
}

#[tokio::test]
async fn workflow_recovery_sees_an_earlier_attempts_pending_task() -> TestResult {
    let mut scenario = Scenario::configured(agent(), None, 3).await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, timeout()).await?;
    scenario.tick().await?;
    let second = scenario.claim().await?;
    prior_mcp_write(&scenario, &first, "task_pending").await?;
    assert_eq!(expire_attempt(&scenario, &second).await?, "needs_attention");
    scenario.tick().await?;
    assert_uncertain(&scenario, 2).await
}

#[tokio::test]
async fn workflow_harvest_checks_every_earlier_attempt_before_retrying() -> TestResult {
    let mut scenario = Scenario::configured(agent(), None, 4).await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, timeout()).await?;
    scenario.tick().await?;
    scenario.finish(&scenario.claim().await?, timeout()).await?;
    scenario.tick().await?;
    let third = scenario.claim().await?;
    prior_mcp_write(&scenario, &first, "succeeded").await?;
    scenario.finish(&third, timeout()).await?;
    scenario.tick().await?;
    assert_uncertain(&scenario, 3).await
}

#[tokio::test]
async fn workflow_rechecks_pending_retries_after_backoff() -> TestResult {
    let mut root = agent();
    root["retry"] =
        json!({"maxAttempts":2,"initialDelayMs":2000,"backoffRate":1,"maxDelayMs":2000});
    let mut scenario = Scenario::new(root).await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, timeout()).await?;
    scenario.tick().await?;
    assert_eq!(scenario.snapshot().await?.invocations.pending, 1);
    prior_mcp_write(&scenario, &first, "sent").await?;
    scenario.now += TimeDelta::seconds(2);
    scenario.tick().await?;
    assert_uncertain(&scenario, 1).await
}

#[tokio::test]
async fn cancellation_waits_for_the_run_and_preserves_attention() -> TestResult {
    for attention in [false, true] {
        let mut scenario = Scenario::new(agent()).await?;
        scenario.tick().await?;
        let run = scenario.claim().await?;
        scenario.cancel().await?;
        scenario.tick().await?;
        assert!(matches!(
            scenario.snapshot().await?.status,
            WorkflowStatus::Running {}
        ));
        scenario
            .finish(
                &run,
                if attention {
                    Finished::NeedsAttention
                } else {
                    timeout()
                },
            )
            .await?;
        scenario.tick().await?;
        assert!(matches!(
            scenario.terminal(1).await?.status,
            WorkflowStatus::Cancelled {}
        ));
        let status: String = query_scalar("SELECT status::text FROM run WHERE application_id = $1 AND id = $2 AND cancel_requested_at IS NOT NULL")
            .bind(scenario.fixture.id.0).bind(run.fence.run_id.0).fetch_one(&scenario.fixture.pool).await?;
        assert_eq!(
            status,
            if attention {
                "needs_attention"
            } else {
                "cancelled"
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn gateway_invalidation_releases_the_workflow_reservation_once() -> TestResult {
    let mut scenario = Scenario::configured(agent(), Some(60), 2).await?;
    for name in ["rotated", "rotated-again"] {
        query("UPDATE application SET tool_gateway_name = $2 WHERE id = $1")
            .bind(scenario.fixture.id.0)
            .bind(name)
            .execute(&scenario.fixture.pool)
            .await?;
        if name == "rotated" {
            scenario.tick().await?;
        }
        assert_eq!(balance(&scenario.fixture).await?, (0, 0));
    }
    assert!(
        matches!(scenario.terminal(0).await?.status, WorkflowStatus::Failed { failure }
        if failure.code == WorkflowFailureCode::ToolGatewayUnavailable)
    );
    Ok(())
}

#[tokio::test]
async fn deadline_cancels_queued_run_and_fails_workflow() -> TestResult {
    let mut scenario = Scenario::configured(agent(), Some(60), 2).await?;
    scenario.tick().await?;
    scenario.now += TimeDelta::hours(1);
    let mut busy = scenario.fixture.pool.begin().await?;
    query("SELECT id FROM run WHERE application_id = $1 AND workflow_id = $2 FOR UPDATE")
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .execute(&mut *busy)
        .await?;
    tokio::time::timeout(crate::DB_TIMEOUT, scenario.tick()).await??;
    assert!(matches!(
        scenario.snapshot().await?.status,
        WorkflowStatus::Running {}
    ));
    busy.rollback().await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(1).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::DeadlineExceeded)
    );
    assert_eq!(balance(&scenario.fixture).await?, (0, 0));
    assert!(
        query_scalar::<_, bool>(
            "SELECT status = 'cancelled' FROM run WHERE application_id = $1 AND workflow_id = $2"
        )
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .fetch_one(&scenario.fixture.pool)
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn incompatible_profile_fails_without_leaking_the_attempt_session() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    query(
        "UPDATE profile_revision pr SET capabilities = '{}' FROM application_profile ap
           WHERE ap.application_id = $1 AND pr.profile_id = ap.profile_id",
    )
    .bind(scenario.fixture.id.0)
    .execute(&scenario.fixture.pool)
    .await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(0).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::InvocationFailed)
    );
    assert!(
        !query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM session WHERE application_id = $1 AND workflow_id = $2)"
        )
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .fetch_one(&scenario.fixture.pool)
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn gateway_node_inherits_workflow_grant_and_authority() -> TestResult {
    let mut root = agent();
    root["gateway"] = json!(true);
    let mut scenario = Scenario::new(root).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    assert!(run.gateway_requested);
    let gateway = patina_store::gateway::live_gateway(&scenario.fixture.pool, run.fence)
        .await?
        .ok_or("no live grant")?;
    assert_eq!(gateway.token.as_str(), "workflow-test-only-bearer");
    assert_eq!(gateway.authority.workflow_id, Some(scenario.id.0));
    assert_eq!(
        (
            gateway.authority.product_fence,
            gateway.authority.grant_generation
        ),
        (7, 2)
    );
    Ok(())
}

#[tokio::test]
async fn rotated_gateway_node_fails_without_opening_a_run() -> TestResult {
    let mut root = agent();
    root["gateway"] = json!(true);
    let mut scenario = Scenario::new(root).await?;
    query("UPDATE application SET tool_gateway_name='changed' WHERE id=$1")
        .bind(scenario.fixture.id.0)
        .execute(&scenario.fixture.pool)
        .await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(0).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::ToolGatewayUnavailable)
    );
    Ok(())
}

#[tokio::test]
async fn report_problem_takes_the_run_before_the_workflow() -> TestResult {
    use patina_contracts::v1::ProblemCategory;
    let mut scenario = Scenario::configured(agent(), None, 1).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let pool = scenario.fixture.pool.clone();
    let mut decision = pool.begin().await?;
    query("SELECT id FROM run WHERE (application_id, id) = ($1, $2) FOR NO KEY UPDATE")
        .bind(scenario.fixture.id.0)
        .bind(run.fence.run_id.0)
        .execute(&mut *decision)
        .await?;
    let report = tokio::spawn({
        let pool = pool.clone();
        let fence = run.fence;
        async move {
            patina_store::workflows::report_problem(
                &pool,
                fence,
                "call",
                ProblemCategory::Other,
                "stuck".to_owned(),
            )
            .await
        }
    });
    crate::wait_for_row_waiters(&mut decision, 1).await?;
    query("SET LOCAL lock_timeout = '3s'")
        .execute(&mut *decision)
        .await?;
    query("SELECT id FROM workflow WHERE (application_id, id) = ($1, $2) FOR NO KEY UPDATE")
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .execute(&mut *decision)
        .await?;
    decision.commit().await?;
    report.await??;
    Ok(())
}

#[tokio::test]
async fn deferred_branch_and_retry_retain_the_original_workflow_and_agent() -> TestResult {
    use patina_store::catalog::{Publication, Publisher, publish};
    use patina_store::workflows::{SubmitWorkflowOutcome, submit_workflow};

    let (fixture, _) = setup().await?;
    let profile = fixture.profile.0.clone();
    let agent_body = |role: &str, revision: i32| {
        json!({
            "kind":"agent","definition":{"formatVersion":1,"role":role,
                "profile":{"id":profile,"revision":revision},"limits":{"maxOutputTokens":64}}
        })
    };
    let create = |name: &str, body: Value| -> TestResult<Publication> {
        Ok(Publication::Create(serde_json::from_value(
            json!({"name":name,"displayName":name,"body":body}),
        )?))
    };
    let agent = publish(
        &fixture.pool,
        fixture.id,
        "agent",
        Publisher::Operator,
        create("reviewer", agent_body("Original", 1))?,
    )
    .await?;
    let workflow_body = |version: i32| {
        json!({
            "kind":"workflow","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
                "root":{"kind":"sequence","id":"root","steps":[
                    {"kind":"agent","id":"decide","prompt":["Proceed?"],"outputSchema":{"type":"boolean"},
                     "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":profile,"revision":1}}}},
                    {"kind":"if","id":"check","condition":{"kind":"step","id":"decide","path":[]},
                     "whenTrue":{"kind":"agent","id":"review","prompt":["Review"],
                        "agent":{"type":"catalog","id":agent.entry_id,"version":version}}}
                ]}
            }
        })
    };
    let workflow = publish(
        &fixture.pool,
        fixture.id,
        "workflow",
        Publisher::Operator,
        create("check", workflow_body(1))?,
    )
    .await?;
    let mut wire = submission(&fixture);
    wire["definition"] = json!({"type":"catalog","id":workflow.entry_id,"version":1});
    wire["limits"]["maxAttempts"] = json!(2);
    let request = serde_json::from_value(wire)?;
    let id = accept(&fixture, &request).await?;
    let mut scenario = Scenario {
        fixture,
        id,
        now: Utc::now() + TimeDelta::seconds(1),
    };
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, answer("true".into())).await?;
    let f = &scenario.fixture;
    query(
        "INSERT INTO profile_revision(profile_id,revision,adapter_kind,adapter,capabilities,
           settings,deadline_ms,max_output_tokens)
           SELECT profile_id,2,'agent','patina','{}','{}',1000,128 FROM application_profile
           WHERE application_id=$1 AND profile_id=$2",
    )
    .bind(f.id.0)
    .bind(&f.profile.0)
    .execute(&f.pool)
    .await?;
    for (key, entry, body) in [
        ("agent2", agent.entry_id, agent_body("Changed", 2)),
        ("workflow2", workflow.entry_id, workflow_body(2)),
    ] {
        publish(
            &f.pool,
            f.id,
            key,
            Publisher::Operator,
            Publication::Version(entry, serde_json::from_value(json!({"body":body}))?),
        )
        .await?;
    }
    let SubmitWorkflowOutcome::Replayed(replayed) =
        submit_workflow(&f.pool, f.scope("tenant"), "key", &request, Utc::now()).await?
    else {
        return Err("published version displaced the original receipt".into());
    };
    assert_eq!(replayed.id, id);
    for outcome in [timeout(), answer("done".into())] {
        scenario.tick().await?;
        let claim = scenario.claim().await?;
        assert_eq!(claim.instructions, Some(json!({"system":"Original"})));
        assert_eq!(claim.max_output_tokens, 64);
        scenario.finish(&claim, outcome).await?;
    }
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(3).await?.status,WorkflowStatus::Succeeded{result} if result=="done")
    );
    Ok(())
}

#[tokio::test]
async fn old_api_workflows_are_settled_without_decoding_or_resolving_unpinned_requests()
-> TestResult {
    let (fixture, _) = legacy_setup().await?;
    let id = query_scalar(
        "INSERT INTO workflow(application_id,tenant_id,actor_id,accepted_key,digest,request,
                 max_invocations,max_parallel,max_attempts,deadline_at,due_at,rust_owned)
         VALUES($1,'tenant',$2,'legacy',sha256('old'),
             '{\"definition\":{\"version\":1,\"root\":{\"kind\":\"agent\",\"profileId\":\"old\"}}}',
             1,1,1,now()+interval '1 hour',now(),true) RETURNING id",
    )
    .bind(fixture.id.0)
    .bind(fixture.scope("tenant").actor_id)
    .fetch_one(&fixture.pool)
    .await?;
    let mut scenario = Scenario {
        fixture,
        id: WorkflowId(id),
        now: Utc::now() + TimeDelta::seconds(1),
    };
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(0).await?.status,WorkflowStatus::Failed{failure}
        if failure.code==WorkflowFailureCode::Internal && failure.message.contains("pinned definitions"))
    );
    Ok(())
}

#[tokio::test]
async fn stale_batch_time_cannot_complete_an_expired_workflow() -> TestResult {
    let (fixture, _) = setup().await?;
    let mut wire = submission(&fixture);
    wire["definition"]["definition"]["root"] =
        json!({"kind":"value","id":"leaf","value":{"kind":"literal","value":1}});
    let id = accept(&fixture, &serde_json::from_value(wire)?).await?;
    let now = patina_store::workflows::database_now(&fixture.pool).await?;
    query("UPDATE workflow SET deadline_at=$3::timestamptz + interval '10 milliseconds' WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0).bind(id.0).bind(now).execute(&fixture.pool).await?;
    query("SELECT pg_sleep(greatest(0,extract(epoch FROM deadline_at-clock_timestamp()))) FROM workflow WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0).bind(id.0).execute(&fixture.pool).await?;
    let s = Scenario { fixture, id, now };
    assert_eq!(s.advance().await?, 1);
    assert!(
        matches!(s.terminal(0).await?.status, WorkflowStatus::Failed { failure }
            if failure.code == WorkflowFailureCode::DeadlineExceeded)
    );
    let events: Vec<String> = query_scalar(
        "SELECT type FROM workflow_event WHERE application_id=$1 AND workflow_id=$2
         AND type IN ('workflow.failed','workflow.succeeded')",
    )
    .bind(s.fixture.id.0)
    .bind(s.id.0)
    .fetch_all(&s.fixture.pool)
    .await?;
    assert_eq!(events, ["workflow.failed"]);
    Ok(())
}

async fn blocked_by(pool: &sqlx::PgPool, pid: i32) -> TestResult<i32> {
    Ok(tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiter = query_scalar(
                "SELECT pid FROM pg_stat_activity
                 WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))",
            )
            .bind(pid)
            .fetch_optional(pool)
            .await?;
            if let Some(waiter) = waiter {
                return Ok::<_, sqlx::Error>(waiter);
            }
            tokio::task::yield_now().await;
        }
    })
    .await??)
}

#[path = "workflow_ledger.rs"]
mod ledger;
