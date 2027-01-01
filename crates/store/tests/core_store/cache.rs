use super::{Fixture, TestResult, run_messages};
use patina_contracts::admin::{CacheWarningStatus, ModelCallUsage, RunCostReport};
use patina_store::{
    costs::run_cost_report,
    execution::{Finished, finish_run},
    test_support::{finish_model_call, seed_model_call},
};
use serde_json::json;

async fn cache_run(usage: &[(Option<i64>, Option<i64>, Option<i64>)]) -> TestResult<RunCostReport> {
    let fixture = Fixture::new(4, None).await?;
    let run = run_messages::claimed(&fixture).await?;
    for &(input_tokens, cache_read_tokens, cache_write_tokens) in usage {
        let call = seed_model_call(&fixture.pool, run, "fixture", false).await?;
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

#[tokio::test]
async fn compatible_call_with_zero_cache_write_price_and_no_reported_cache_writes_is_priced()
-> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let key_name = format!("compat-cost-{}", uuid::Uuid::now_v7());
    let patina_store::admin::provider_keys::CreateProviderKey::Created(_) =
        patina_store::admin::provider_keys::create(
            &fixture.pool,
            &key_name,
            "openai_compatible",
            Some("http://127.0.0.1:8080/v1"),
            patina_store::admin::provider_keys::VerifiedSecret {
                sealed: b"sealed".to_vec(),
                key_id: "steer-test",
                hint: "1111".into(),
                models: json!([{"id": "gpt-4o", "displayName": null, "efforts": []}]),
            },
        )
        .await?
    else {
        return Err("expected created key".into());
    };
    sqlx::query(
        "UPDATE profile_revision SET credential_ref = $2, settings = jsonb_build_object('model', 'gpt-4o')
         WHERE profile_id = $1",
    )
    .bind(&fixture.profile.0)
    .bind(format!("apikey:{key_name}"))
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO operator_model_price
            (provider, model, effective_from, uncached_input, cache_read, cache_write, output)
         VALUES ('openai_compatible', 'gpt-4o', '2024-01-01T00:00:00Z', 1, 0.5, 0, 2)",
    )
    .execute(&fixture.pool)
    .await?;
    let run = run_messages::claimed(&fixture).await?;
    let call = seed_model_call(&fixture.pool, run, "gpt-4o", false).await?;
    finish_model_call(
        &fixture.pool,
        call,
        &ModelCallUsage {
            input_tokens: Some(100),
            cache_read_tokens: Some(20),
            cache_write_tokens: None,
            output_tokens: Some(10),
            reasoning_tokens: None,
        },
    )
    .await?;
    finish_run(&fixture.pool, run, Finished::Cancelled).await?;
    let report = run_cost_report(&fixture.pool, run.run_id)
        .await?
        .ok_or("missing report")?;
    assert_eq!(report.calls.len(), 1);
    assert!(matches!(
        report.calls[0].status,
        patina_contracts::admin::ModelCostStatus::Priced
    ));
    assert_eq!(report.calls[0].cost_usd.as_deref(), Some("0.00011"));
    Ok(())
}
