use super::{Fixture, TestResult, run_messages};
use patina_contracts::admin::{CacheWarningStatus, ModelCallUsage, RunCostReport};
use patina_store::{
    costs::{ModelCall, finish_model_call, run_cost_report, start_model_call},
    execution::{Finished, finish_run},
};
use serde_json::json;

async fn cache_run(usage: &[(Option<i64>, Option<i64>, Option<i64>)]) -> TestResult<RunCostReport> {
    let fixture = Fixture::new(4, None).await?;
    fixture.pin_legacy().await?;
    let run = run_messages::claimed(&fixture).await?;
    for &(input_tokens, cache_read_tokens, cache_write_tokens) in usage {
        let ModelCall::Started(call) =
            start_model_call(&fixture.pool, run, "fixture", false).await?
        else {
            return Err("expected a call".into());
        };
        finish_model_call(
            &fixture.pool,
            call,
            &ModelCallUsage {
                input_tokens,
                cache_read_tokens,
                cache_write_tokens,
                ..Default::default()
            },
        )
        .await?;
    }
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;
    sqlx::query("UPDATE operator_model_call SET started_at='2026-01-01' WHERE application_id=$1 AND run_id=$2")
        .bind(fixture.id.0).bind(run.run_id.0).execute(&fixture.pool).await?;
    Ok(run_cost_report(&fixture.pool, run.run_id)
        .await?
        .ok_or("missing report")?)
}

#[tokio::test]
async fn cache_warning_uses_exact_sums_and_five_measured_calls() -> TestResult {
    use CacheWarningStatus::{Insufficient, Low, Ok as Healthy};
    for (read, status) in [(4999, Low), (5000, Healthy), (5001, Healthy)] {
        let report = cache_run(&[(Some(10000), Some(read), None); 5]).await?;
        assert_eq!(report.cache_warning.status, status);
    }
    let mut usage = [(Some(100), Some(80), Some(20)); 5];
    usage[0] = (Some(600), Some(0), None);
    usage[4].1 = None;
    let report = cache_run(&usage).await?;
    assert_eq!(report.cache_warning.status, Insufficient);
    assert_eq!(report.cache_warning.cache.measured_calls, 4);
    assert_eq!(report.cache_warning.cache.input_tokens, 900);
    assert_eq!(report.totals.input_tokens, 1000);
    assert_eq!(
        json!(report.totals.after_first_cache),
        json!({
            "inputTokens":300,"readTokens":240,"share":0.8,"measuredCalls":3,"eligibleCalls":4
        })
    );
    Ok(())
}

#[tokio::test]
async fn cache_excludes_invalid_pairs_but_keeps_real_zero_and_skips_only_the_first_row()
-> TestResult {
    let report = cache_run(&[
        (Some(200), None, None),
        (Some(100), Some(0), Some(100)),
        (Some(0), Some(0), None),
        (None, Some(1), None),
        (Some(100), Some(101), None),
        (Some(100), Some(99), Some(2)),
        (Some(300), Some(240), None),
    ])
    .await?;
    assert_eq!(
        json!(report.totals.after_first_cache),
        json!({
            "eligibleCalls":6,"measuredCalls":2,"inputTokens":400,"readTokens":240,"share":0.6
        })
    );
    let unknown = cache_run(&[(Some(100), None, None); 5]).await?;
    assert_eq!(
        unknown.cache_warning.status,
        CacheWarningStatus::Insufficient
    );
    assert_eq!(unknown.cache_warning.cache.share, None);
    assert_eq!(unknown.totals.after_first_cache.share, None);
    assert_eq!(unknown.totals.after_first_cache.measured_calls, 0);
    Ok(())
}
