use super::*;
use patina_contracts::admin::ModelCallUsage;
use patina_store::costs::{ModelCall, finish_model_call, start_model_call};

async fn metered_ordinary() -> TestResult<(Fixture, ClaimedRun)> {
    let (f, _) = setup().await?;
    super::super::ordinary(&f, "tenant", "ordinary").await?;
    let registration = worker(&f).await?;
    let run = claim_run(&f.pool, &registration, Some(f.id), 60_000, 120_000)
        .await?
        .ok_or("missing claim")?;
    registration.expire(&f.pool).await?;
    Ok((f, run))
}

#[tokio::test]
async fn abandoned_cost_survives_maintenance_until_exact_usage() -> TestResult {
    use patina_store::costs::{cost_report, reserve_recovery_cost, run_cost_report, top_cost_runs};
    let (f, run) = metered_ordinary().await?;
    let pool = &f.pool;
    let ModelCall::Started(call) = start_model_call(pool, run.fence, "gpt-4.1", false).await?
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
    patina_store::retention::delete_expired_runs(pool, Some(f.id), 10).await?;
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
    let (f, run) = metered_ordinary().await?;
    let ModelCall::Started(call) = start_model_call(&f.pool, run.fence, "gpt-4.1", false).await?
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
    let mut scenario = Scenario::new(json!({"kind":"map","id":"documents","maxItems":3,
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
