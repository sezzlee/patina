use super::*;
use patina_contracts::admin::ModelCallUsage;
use patina_store::{
    costs::{CallCreditEstimate, ModelCall, authorize_model_call, finish_model_call},
    credits::{ReconciliationWrite, find_run_accounting, reconcile_attempt_usage},
    retention::{delete_expired_runs, purge_expired_run_events},
    settlements::{SettlementOffset, read_settlements},
    workflows::{delete_workflow, workflow_turn},
};

fn estimate(input_tokens: i64) -> CallCreditEstimate {
    CallCreditEstimate {
        input_tokens,
        output_tokens: 5,
        search_microusd: 0,
    }
}

#[tokio::test]
async fn workflow_deleted_child_stays_private_and_late_usage_is_capped() -> TestResult {
    for limit in [Some(60), None] {
        let mut scenario = Scenario::configured(agent(), limit, 1).await?;
        let fixture = &scenario.fixture;
        if limit.is_none() {
            configure_credit(fixture, 60).await?;
        }
        scenario.tick().await?;
        let fixture = &scenario.fixture;
        let pool = &fixture.pool;
        let run = scenario.claim().await?;
        let ModelCall::Started(call) =
            authorize_model_call(pool, run.fence, "gpt-4.1", estimate(30)).await?
        else {
            return Err("call denied".into());
        };
        finish_model_call(pool, call, &ModelCallUsage::default()).await?;
        scenario.finish(&run, answer("{}".into())).await?;
        scenario.advance().await?;
        let app = fixture.id;
        let scope = fixture.scope("tenant");
        patina_store::settlements::settlement_cursor_key(pool, app).await?;
        patina_store::settlements::publish_pending(pool, Some(app), 10).await?;
        delete_workflow(pool, scope, scenario.id).await?;
        query("UPDATE run SET finished_at=now()-interval '100 years' WHERE application_id=$1 AND workflow_id=$2")
            .bind(app.0).bind(scenario.id.0).execute(pool).await?;
        purge_expired_run_events(pool, Some(app), 1).await?;
        assert_eq!(delete_expired_runs(pool, Some(app), 1).await?, 1);
        let attempt: uuid::Uuid = query_scalar(
            "SELECT attempt_id FROM credit_reservation WHERE application_id=$1 AND run_id=$2
             AND workflow_id=$3 AND actor_id IS NULL AND session_id IS NULL",
        )
        .bind(app.0)
        .bind(run.fence.run_id.0)
        .bind(scenario.id.0)
        .fetch_one(pool)
        .await?;
        let evidence = serde_json::from_value(json!({
            "attemptId":attempt,"allocationRevision":1,"epoch":0,"sourceSequence":1,
            "basis":"adjustment","inputTokens":1,"outputTokens":0
        }))?;
        assert!(matches!(
            reconcile_attempt_usage(pool, app, "tenant", run.fence.run_id, &evidence).await?,
            ReconciliationWrite::NotFound
        ));
        assert!(
            find_run_accounting(pool, scope, run.fence.run_id)
                .await?
                .is_none()
        );
        let feed = read_settlements(pool, app, SettlementOffset::Snapshot(None), None, 100)
            .await?
            .ok_or("missing feed")?;
        assert!(
            feed.rows
                .iter()
                .all(|row| row.subject_id != run.fence.run_id.0)
        );
        finish_model_call(
            pool,
            call,
            &ModelCallUsage {
                input_tokens: Some(60),
                output_tokens: Some(20),
                ..Default::default()
            },
        )
        .await?;
        if limit.is_some() {
            let error = query(
                "INSERT INTO credit_entry(application_id,tenant_id,run_id,revision,kind,held_delta,committed_delta)
                 SELECT application_id,tenant_id,run_id,revision+1,'adjustment',0,1 FROM credit_reservation
                 WHERE application_id=$1 AND run_id=$2",
            )
            .bind(app.0)
            .bind(run.fence.run_id.0)
            .execute(pool)
            .await
            .expect_err("an adjustment cannot exceed the closed root");
            assert_eq!(
                error.as_database_error().and_then(|db| db.table()),
                Some("workflow_credit_reservation")
            );
        }
        assert_eq!(balance(fixture).await?, (0, limit.unwrap_or(80)));
    }
    Ok(())
}

#[tokio::test]
async fn workflow_cancel_before_first_call_returns_entire_hold() -> TestResult {
    let mut scenario = Scenario::configured(agent(), Some(60), 1).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    scenario.finish(&run, Finished::Cancelled).await?;
    let fixture = &scenario.fixture;
    let remaining:i64=query_scalar("SELECT remaining FROM workflow_credit_reservation WHERE application_id=$1 AND workflow_id=$2")
        .bind(fixture.id.0).bind(scenario.id.0).fetch_one(&fixture.pool).await?;
    assert_eq!(remaining, 60);
    scenario.advance().await?;
    assert_eq!(balance(fixture).await?, (0, 0));
    query("UPDATE credit_reservation SET review_at=now()-interval '1 hour' WHERE application_id=$1 AND status='pending'")
        .bind(fixture.id.0).execute(&fixture.pool).await?;
    query("SELECT expire_credit_reviews(100)")
        .execute(&fixture.pool)
        .await?;
    assert_eq!(balance(fixture).await?, (0, 0));
    Ok(())
}

async fn prior_month() -> TestResult<Scenario> {
    let scenario = Scenario::configured(agent(), Some(60), 1).await?;
    let fixture = &scenario.fixture;
    query("WITH prior AS (INSERT INTO credit_budget(application_id,tenant_id,period_start,allocation_revision,ceiling,held)
        VALUES ($1,'tenant',(credit_period_start()-interval '1 month')::date,1,100,60) RETURNING period_start),
        moved AS (UPDATE workflow_credit_reservation SET period_start=prior.period_start FROM prior WHERE application_id=$1 AND workflow_id=$2)
        UPDATE credit_budget SET held=0 WHERE application_id=$1 AND tenant_id='tenant' AND period_start=credit_period_start()")
        .bind(fixture.id.0).bind(scenario.id.0).execute(&fixture.pool).await?;
    Ok(scenario)
}

async fn revoke(fixture: &Fixture) -> TestResult {
    query("WITH latest AS (INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
        VALUES ($1,'tenant',2,100,20,1,1,0,true) RETURNING revision)
        UPDATE credit_budget SET allocation_revision=latest.revision FROM latest WHERE application_id=$1 AND tenant_id='tenant' AND period_start=credit_period_start()")
        .bind(fixture.id.0).execute(&fixture.pool).await?;
    Ok(())
}

#[tokio::test]
async fn workflow_prior_month_revocation_blocks_admission() -> TestResult {
    let mut scenario = prior_month().await?;
    revoke(&scenario.fixture).await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(0).await?.status, WorkflowStatus::Failed { failure } if failure.code==WorkflowFailureCode::BudgetExhausted)
    );
    Ok(())
}

#[tokio::test]
async fn workflow_prior_month_revocation_blocks_outbound_call() -> TestResult {
    let mut scenario = prior_month().await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    revoke(&scenario.fixture).await?;
    assert!(matches!(
        authorize_model_call(&scenario.fixture.pool, run.fence, "gpt-4.1", estimate(5)).await?,
        ModelCall::CreditExhausted(_)
    ));
    Ok(())
}

#[tokio::test]
async fn workflow_affordable_call_under_smaller_root_than_attempt_maximum() -> TestResult {
    let mut scenario = Scenario::configured(agent(), Some(60), 1).await?;
    let fixture = &scenario.fixture;
    query(
        "UPDATE credit_allocation SET ceiling=1000,max_attempt_charge=1000 WHERE application_id=$1",
    )
    .bind(fixture.id.0)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE credit_budget SET ceiling=1000,held=500 WHERE application_id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    query("UPDATE workflow_credit_reservation SET ceiling=500,remaining=500 WHERE application_id=$1 AND workflow_id=$2").bind(fixture.id.0).bind(scenario.id.0).execute(&fixture.pool).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let pool = &scenario.fixture.pool;
    let ModelCall::Started(call) =
        authorize_model_call(pool, run.fence, "gpt-4.1", estimate(5)).await?
    else {
        return Err("affordable call rejected".into());
    };
    finish_model_call(
        pool,
        call,
        &ModelCallUsage {
            input_tokens: Some(5),
            output_tokens: Some(5),
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(workflow_turn(pool, run.fence).await?.remaining, Some(490));
    Ok(())
}

#[tokio::test]
async fn workflow_note_refunds_only_unspent_legacy_credit() -> TestResult {
    let mut scenario = Scenario::configured(agent(), Some(100), 1).await?;
    query("UPDATE credit_allocation SET max_attempt_charge=50 WHERE application_id=$1")
        .bind(scenario.fixture.id.0)
        .execute(&scenario.fixture.pool)
        .await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let pool = &scenario.fixture.pool;
    let result:String=query_scalar("SELECT record_credit_usage($1,'tenant',$2,NULL,1,'run_cumulative',0,1,true,20,10,false,false)")
        .bind(scenario.fixture.id.0).bind(run.fence.run_id.0).fetch_one(pool).await?;
    assert_eq!(result, "applied");
    assert_eq!(workflow_turn(pool, run.fence).await?.remaining, Some(70));
    Ok(())
}

#[tokio::test]
async fn delegated_overshoot_is_capped_at_the_slice() -> TestResult {
    use patina_store::costs::delegation::{self, Reservation};
    let mut scenario = Scenario::configured(agent(), Some(60), 1).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let pool = &scenario.fixture.pool;
    let measured = |input| ModelCallUsage {
        input_tokens: Some(input),
        output_tokens: Some(5),
        ..Default::default()
    };
    let ModelCall::Started(parent) =
        authorize_model_call(pool, run.fence, "gpt-4.1", estimate(5)).await?
    else {
        return Err("parent call denied".into());
    };
    finish_model_call(pool, parent, &measured(5)).await?;
    let id = uuid::Uuid::now_v7();
    let Reservation::Reserved(slice) = delegation::reserve(pool, run.fence, id).await? else {
        return Err("slice not reserved".into());
    };
    assert_eq!(slice, 25);
    let ModelCall::Started(child) =
        delegation::authorize(pool, run.fence, id, "gpt-4.1", estimate(15)).await?
    else {
        return Err("delegated call denied".into());
    };
    finish_model_call(pool, child, &measured(75)).await?;
    let (credits, _) = delegation::release(pool, run.fence, id).await?;
    assert_eq!(credits, 25);
    let remaining: i64 = query_scalar(
        "SELECT remaining FROM workflow_credit_reservation WHERE application_id=$1 AND workflow_id=$2",
    )
    .bind(scenario.fixture.id.0)
    .bind(scenario.id.0)
    .fetch_one(pool)
    .await?;
    assert_eq!(remaining, 25);
    Ok(())
}
