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
        let mut scenario = Scenario::with_policy(agent(), limit, 1, true).await?;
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
async fn delegated_overshoot_is_capped_at_the_slice_and_cache_counts_the_child_call() -> TestResult
{
    use patina_store::costs::delegation::{self, Reservation};
    let mut scenario = Scenario::configured(agent(), Some(60), 1).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let pool = &scenario.fixture.pool;
    let measured = |input| ModelCallUsage {
        input_tokens: Some(input),
        cache_read_tokens: Some(0),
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
    let report = patina_store::costs::run_cost_report(pool, run.fence.run_id)
        .await?
        .ok_or("missing run")?;
    assert_eq!(report.cache_warning.cache.measured_calls, 2);
    assert_eq!(report.totals.after_first_cache.input_tokens, 75);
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

#[tokio::test]
async fn credit_wait_rechecks_lease_and_deadline_before_authorizing() -> TestResult {
    for workflow in [false, true] {
        for deadline in [false, true] {
            let mut s = Scenario::configured(agent(), Some(60), 1).await?;
            if workflow {
                s.tick().await?;
            } else {
                let f = &s.fixture;
                let session = f.session("tenant").await?;
                let input = json!({});
                let mut admission = f.admission(session, "ordinary", &[7; 32], &input);
                admission.deadline_ms = Some(60_000);
                assert!(matches!(
                    patina_store::runs::accept_run(&f.pool, &admission).await?,
                    patina_store::runs::AcceptRunOutcome::Accepted(_)
                ));
            }
            let run = s.claim().await?.fence;
            let f = &s.fixture;
            let pool = &f.pool;
            let before = balance(f).await?;
            let mut hold = pool.begin().await?;
            let pid = query_scalar("SELECT pg_backend_pid() FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant' FOR NO KEY UPDATE")
                .bind(f.id.0).fetch_one(&mut *hold).await?;
            let column = if deadline {
                "execution_deadline_at"
            } else {
                "lease_expires_at"
            };
            // The call must reach the credit lock before this passes; leave room for a loaded runner.
            query(sqlx::AssertSqlSafe(format!("UPDATE run SET {column}=clock_timestamp()+interval '2 seconds' WHERE application_id=$1 AND id=$2")))
                .bind(f.id.0).bind(run.run_id.0).execute(pool).await?;
            let release = async {
                blocked_by(pool, pid).await?;
                query(sqlx::AssertSqlSafe(format!("SELECT pg_sleep(greatest(0,extract(epoch FROM {column}-clock_timestamp()))) FROM run WHERE application_id=$1 AND id=$2")))
                    .bind(f.id.0).bind(run.run_id.0).execute(&mut *hold).await?;
                hold.commit().await?;
                Ok::<_, Box<dyn std::error::Error>>(())
            };
            let (auth, wait) = tokio::join!(
                authorize_model_call(pool, run, "gpt-4.1", estimate(5)),
                release
            );
            wait?;
            assert!(matches!(
                (deadline, auth?),
                (false, ModelCall::FenceLost) | (true, ModelCall::DeadlineExceeded)
            ));
            assert_eq!(balance(f).await?, before);
            let counts: (i64, i64) = query_as("SELECT (SELECT count(*) FROM operator_model_call WHERE application_id=$1 AND run_id=$2),
                (SELECT count(*) FROM model_call_credit WHERE application_id=$1 AND run_id=$2)")
                .bind(f.id.0).bind(run.run_id.0).fetch_one(pool).await?;
            assert_eq!(counts, (0, 0));
        }
    }
    Ok(())
}

async fn metered_ordinary(maximum: i64) -> TestResult<(Fixture, ClaimedRun)> {
    let (f, _) = legacy_setup().await?;
    super::super::enable_metering(&f, 100, maximum).await?;
    super::super::ordinary(&f, "tenant", "ordinary").await?;
    let registration = worker(&f).await?;
    let run = claim_run(&f.pool, &registration, Some(f.id), 60_000, 120_000)
        .await?
        .ok_or("missing claim")?;
    registration.expire(&f.pool).await?;
    Ok((f, run))
}

#[tokio::test]
async fn ordinary_refused_first_call_refunds_entire_hold() -> TestResult {
    let (f, run) = metered_ordinary(40).await?;
    assert!(matches!(
        authorize_model_call(&f.pool, run.fence, "gpt-4.1", estimate(96)).await?,
        ModelCall::CreditExhausted(_)
    ));
    let evidence: (i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM operator_model_call WHERE application_id=$1 AND run_id=$2),
         (SELECT count(*) FROM credit_observation WHERE application_id=$1 AND run_id=$2)",
    )
    .bind(f.id.0)
    .bind(run.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(evidence, (0, 0));
    finish_run(
        &f.pool,
        run.fence,
        Finished::Failed(RunFailure {
            code: FailureCode::ProviderError,
            message: "refused".into(),
            reason: None,
        }),
    )
    .await?;
    assert_eq!(balance(&f).await?, (0, 0));
    query("UPDATE credit_reservation SET review_at=now()-interval '1 hour' WHERE application_id=$1 AND status='pending'")
        .bind(f.id.0).execute(&f.pool).await?;
    query("SELECT expire_credit_reviews(100)")
        .execute(&f.pool)
        .await?;
    assert_eq!(balance(&f).await?, (0, 0));
    Ok(())
}

#[tokio::test]
async fn delegated_usage_draws_from_slice_when_tenant_is_full() -> TestResult {
    use patina_store::costs::delegation::{self, Reservation};
    let (f, run) = metered_ordinary(45).await?;
    let pool = &f.pool;
    let measured = |input| ModelCallUsage {
        input_tokens: Some(input),
        output_tokens: Some(5),
        ..Default::default()
    };
    let ModelCall::Started(parent) =
        authorize_model_call(pool, run.fence, "gpt-4.1", estimate(5)).await?
    else {
        return Err("parent denied".into());
    };
    finish_model_call(pool, parent, &measured(5)).await?;
    let id = uuid::Uuid::now_v7();
    assert!(matches!(
        delegation::reserve(pool, run.fence, id).await?,
        Reservation::Reserved(45)
    ));
    super::super::ordinary(&f, "tenant", "other").await?;
    assert_eq!(balance(&f).await?, (90, 10));
    let ModelCall::Started(child) =
        delegation::authorize(pool, run.fence, id, "gpt-4.1", estimate(5)).await?
    else {
        return Err("child denied".into());
    };
    finish_model_call(pool, child, &measured(15)).await?;
    assert_eq!(delegation::remaining(pool, run.fence, id).await?, Some(25));
    assert_eq!(balance(&f).await?, (70, 30));
    assert_eq!(delegation::release(pool, run.fence, id).await?.0, 20);
    assert_eq!(balance(&f).await?, (45, 30));
    Ok(())
}

#[tokio::test]
async fn abandoned_cost_survives_maintenance_until_exact_usage() -> TestResult {
    use patina_store::costs::{cost_report, reserve_recovery_cost, run_cost_report, top_cost_runs};
    let (f, run) = metered_ordinary(40).await?;
    let pool = &f.pool;
    let ModelCall::Started(call) =
        authorize_model_call(pool, run.fence, "gpt-4.1", estimate(20)).await?
    else {
        return Err("call denied".into());
    };
    reserve_recovery_cost(pool, call, 20).await?;
    finish_run(pool, run.fence, Finished::Cancelled).await?;
    let today = Utc::now().date_naive();
    let filter = serde_json::from_value(
        json!({"applicationId":f.id,"from":today.pred_opt(),"to":today.succ_opt(),"period":"day"}),
    )?;
    let check = async |expected: &str, share: Option<f64>| -> TestResult {
        let report = run_cost_report(pool, run.fence.run_id)
            .await?
            .ok_or("missing report")?;
        assert_eq!(report.calls[0].cost_usd.as_deref(), Some(expected));
        assert_eq!(report.cache_warning.cache.share, share);
        assert_eq!(report.totals.after_first_cache.eligible_calls, 0);
        assert_eq!(report.totals.known_token_cost_usd, expected);
        assert_eq!(
            cost_report(pool, &filter)
                .await?
                .totals
                .known_token_cost_usd,
            expected
        );
        assert_eq!(
            top_cost_runs(pool, &filter).await?.runs[0].cost_usd,
            expected
        );
        Ok(())
    };
    check("0.00004", None).await?;
    query(
        "UPDATE run SET updated_at=now()-interval '11 minutes' WHERE application_id=$1 AND id=$2",
    )
    .bind(f.id.0)
    .bind(run.fence.run_id.0)
    .execute(pool)
    .await?;
    delete_expired_runs(pool, Some(f.id), 10).await?;
    assert_eq!(balance(&f).await?, (0, 20));
    check("0.00004", None).await?;
    let usage = ModelCallUsage {
        input_tokens: Some(5),
        output_tokens: Some(0),
        cache_read_tokens: Some(0),
        cache_write_tokens: Some(0),
        ..Default::default()
    };
    finish_model_call(pool, call, &usage).await?;
    finish_model_call(pool, call, &usage).await?;
    check("0.00001", Some(0.0)).await?;
    assert_eq!(balance(&f).await?, (0, 5));
    Ok(())
}

#[tokio::test]
async fn execution_totals_reconcile_late_measurements_and_search_once() -> TestResult {
    use patina_store::{
        costs::{
            WebSearchUsage, finish_model_call_with_web_search, interrupt_model_call,
            reserve_recovery_cost,
        },
        evidence::{Access, tree},
    };
    let (f, run) = metered_ordinary(40).await?;
    let ModelCall::Started(call) =
        authorize_model_call(&f.pool, run.fence, "gpt-4.1", estimate(20)).await?
    else {
        return Err("call denied".into());
    };
    let totals = async || -> TestResult<Value> {
        let trace = tree(&f.pool, Access::Operator(f.id), run.fence.run_id.0)
            .await?
            .unwrap();
        Ok(json!(trace)["totals"][0].clone())
    };
    reserve_recovery_cost(&f.pool, call, 20).await?;
    interrupt_model_call(&f.pool, call).await?;
    let partial = totals().await?;
    assert_eq!(partial["estimatedInputTokens"], 20);
    assert!(partial["inputTokens"].is_null());
    assert!(partial["costUsd"].is_null());
    for _ in 0..2 {
        finish_model_call_with_web_search(
            &f.pool,
            call,
            &ModelCallUsage {
                input_tokens: Some(5),
                output_tokens: Some(0),
                cache_read_tokens: Some(0),
                cache_write_tokens: Some(0),
                ..Default::default()
            },
            WebSearchUsage {
                requests: Some(2),
                grounded_prompts: None,
            },
        )
        .await?;
    }
    let exact = totals().await?;
    assert_eq!(exact["modelCalls"], 1);
    assert_eq!(exact["inputTokens"], 5);
    assert!(exact["estimatedInputTokens"].is_null());
    assert_eq!(exact["webSearchRequests"], 2);
    assert_eq!(exact["webSearchCostUsd"], "0.02");
    assert_eq!(exact["costUsd"], "0.02001");
    Ok(())
}

#[tokio::test]
async fn cache_excludes_one_first_call_per_workflow_child_and_never_warns_on_the_root_total()
-> TestResult {
    use patina_store::costs::{cost_report, start_model_call};
    let mut scenario = Scenario::legacy(json!({"kind":"map","id":"documents","maxItems":3,
        "items":{"kind":"input","path":[]},"body":agent()}))
    .await?;
    for read in [11, 83, 11] {
        scenario.tick().await?;
        let run = scenario.claim().await?;
        let pool = &scenario.fixture.pool;
        for cached in [0, read] {
            let ModelCall::Started(call) =
                start_model_call(pool, run.fence, "fixture", false).await?
            else {
                return Err("expected call".into());
            };
            finish_model_call(
                pool,
                call,
                &ModelCallUsage {
                    input_tokens: Some(100),
                    cache_read_tokens: Some(cached),
                    ..Default::default()
                },
            )
            .await?;
        }
        scenario.finish(&run, answer("{}".into())).await?;
    }
    let today = Utc::now().date_naive();
    let filter = serde_json::from_value(json!({
        "applicationId":scenario.fixture.id,"from":today.pred_opt(),"to":today.succ_opt(),"period":"day"
    }))?;
    let report = cost_report(&scenario.fixture.pool, &filter).await?;
    assert_eq!(report.totals.model_calls, 6);
    assert_eq!(report.totals.after_first_cache.measured_calls, 3);
    assert_eq!(report.totals.after_first_cache.read_tokens, 105);
    assert_eq!(report.low_cache_run_count, 0);
    Ok(())
}
