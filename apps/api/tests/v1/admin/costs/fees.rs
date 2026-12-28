use chrono::NaiveDate;
use patina_store::{costs::WebSearchUsage, test_support::finish_model_call_with_web_search};

use super::*;

const FEES: &str = "/admin/v1/costs/subscription-fees";

#[tokio::test]
async fn admin_costs_subscription_has_usage_and_separate_monthly_fees() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let fee_month = Utc::now().date_naive().with_day(1).ok_or("missing month")?;
    let next = fee_month
        .checked_add_months(chrono::Months::new(1))
        .ok_or("missing next month")?;
    let account: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider) VALUES ($1, 'chatgpt') RETURNING id",
    )
    .bind(format!("cost-sub-{}", Uuid::now_v7()))
    .fetch_one(&fixture.pool)
    .await?;
    let fee = json!({ "accountId": account, "effectiveMonth": fee_month, "monthlyFeeUsd": "20" });
    let created = admin(&router, "POST", FEES, Some(fee.clone())).await?;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.json);
    assert_eq!(
        admin(&router, "POST", FEES, Some(fee)).await?.status,
        StatusCode::CONFLICT
    );
    let listed = admin(&router, "GET", &format!("{FEES}?accountId={account}"), None).await?;
    assert_eq!(listed.json["revisions"], json!([created.json]));
    let (run, _) = claim_with_key(&fixture).await?;
    assign_subscription(&fixture, run, account).await?;
    let usage = ModelCallUsage {
        input_tokens: Some(300_000),
        cache_read_tokens: Some(100_000),
        cache_write_tokens: Some(0),
        output_tokens: Some(2_000),
        ..ModelCallUsage::default()
    };
    for model in ["gpt-5.4", "no-list-price"] {
        let call = seed_model_call(&fixture.pool, run, model, true).await?;
        finish_model_call(&fixture.pool, call, &usage).await?;
    }
    let incomplete = seed_model_call(&fixture.pool, run, "gpt-5.4", true).await?;
    finish_model_call(&fixture.pool, incomplete, &ModelCallUsage::default()).await?;
    let per_run = admin(
        &router,
        "GET",
        &format!("/admin/v1/costs/runs/{}", run.run_id.0),
        None,
    )
    .await?;
    // Above 272k input tokens, (200k × 5 + 100k × 0.5 + 2k × 22.5) / 1M.
    assert_eq!(per_run.json["totals"]["subscriptionEstimateUsd"], "1.095");
    assert_eq!(per_run.json["totals"]["subscriptionUnpricedCalls"], 2);
    assert_eq!(per_run.json["totals"]["subscriptionRuns"], 1);
    assert_eq!(per_run.json["totals"]["subscriptionCalls"], 3);
    assert_eq!(per_run.json["calls"][0]["status"], "subscription");
    assert_eq!(per_run.json["calls"][0]["credentialId"], json!(account));
    assert_eq!(per_run.json["calls"][0]["usage"]["inputTokens"], 300_000);
    assert!(per_run.json["calls"][0]["priceRevisionId"].is_null());
    assert!(per_run.json["calls"][0]["priceSource"].is_null());
    assert!(per_run.json["calls"][0]["costUsd"].is_null());
    assert_subscription_total(&router, account, fee_month, next).await
}

async fn searched_call(
    fixture: &Fixture,
    run: RunFence,
    model: &str,
    subscription: bool,
    search: WebSearchUsage,
) -> TestResult {
    let call = seed_model_call(&fixture.pool, run, model, subscription).await?;
    let tokens = ModelCallUsage {
        input_tokens: Some(100),
        cache_read_tokens: Some(20),
        cache_write_tokens: Some(10),
        output_tokens: Some(30),
        reasoning_tokens: Some(5),
    };
    finish_model_call_with_web_search(&fixture.pool, call, &tokens, search).await?;
    Ok(())
}

async fn run_calls(router: &Router, run: RunFence) -> TestResult<Value> {
    let path = format!("/admin/v1/costs/runs/{}", run.run_id.0);
    let report = admin(router, "GET", &path, None).await?;
    assert_eq!(report.status, StatusCode::OK, "{}", report.json);
    Ok(report.json)
}

#[tokio::test]
async fn admin_costs_add_provider_search_fees_to_api_key_calls_only() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let two_searches = WebSearchUsage {
        requests: Some(2),
        grounded_prompts: None,
    };

    let (openai, _) = claim_with_key(&fixture).await?;
    searched_call(&fixture, openai, "gpt-4o", false, WebSearchUsage::default()).await?;
    searched_call(&fixture, openai, "gpt-4o", false, two_searches).await?;
    let report = run_calls(&router, openai).await?;
    let unsearched = report["calls"][0]["costUsd"].as_str().ok_or("unpriced")?;
    let searched = report["calls"][1]["costUsd"].as_str().ok_or("unpriced")?;
    assert_eq!(report["calls"][1]["webSearchRequests"], 2);
    assert_eq!(report["calls"][1]["webSearchCostUsd"], "0.02");
    let added = searched.parse::<f64>()? - unsearched.parse::<f64>()?;
    assert!(
        (added - 0.02).abs() < 1e-9,
        "search fee added to token cost: {added}"
    );
    assert_eq!(report["totals"]["webSearchRequests"], 2);
    assert_eq!(report["totals"]["webSearchCostUsd"], "0.02");

    let (subscribed, _) = claim_with_key(&fixture).await?;
    let account: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider) VALUES ($1, 'chatgpt') RETURNING id",
    )
    .bind(format!("search-sub-{}", Uuid::now_v7()))
    .fetch_one(&fixture.pool)
    .await?;
    assign_subscription(&fixture, subscribed, account).await?;
    searched_call(&fixture, subscribed, "gpt-4o", true, two_searches).await?;
    let report = run_calls(&router, subscribed).await?;
    assert_eq!(report["calls"][0]["webSearchRequests"], 2);
    assert_eq!(report["calls"][0]["webSearchCostUsd"], "0");
    assert!(report["calls"][0]["costUsd"].is_null());
    Ok(())
}

async fn assign_subscription(fixture: &Fixture, run: RunFence, account: Uuid) -> TestResult {
    query("UPDATE attempt SET provider_key_id = NULL, subscription_account_id = $3 WHERE run_id = $1 AND fence = $2")
        .bind(run.run_id.0).bind(run.fence).bind(account).execute(&fixture.pool).await?;
    Ok(())
}

async fn assert_subscription_total(
    router: &Router,
    account: Uuid,
    month: NaiveDate,
    next: NaiveDate,
) -> TestResult {
    let path = format!(
        "/admin/v1/costs/report?from={month}&to={next}&period=month&credentialId={account}"
    );
    let report = admin(router, "GET", &path, None).await?;
    assert_eq!(report.status, StatusCode::OK, "{}", report.json);
    assert_eq!(report.json["totals"]["subscriptionCalls"], 3);
    assert_eq!(report.json["totals"]["subscriptionEstimateUsd"], "1.095");
    assert_eq!(report.json["totals"]["subscriptionUnpricedCalls"], 2);
    assert_eq!(report.json["totals"]["runs"], 1);
    assert_eq!(
        report.json["runCounts"]["credential"][account.to_string()],
        1
    );
    assert_eq!(
        report.json["groups"][0]["totals"]["subscriptionEstimateUsd"],
        "1.095"
    );
    assert_eq!(report.json["totals"]["knownTokenCostUsd"], "0");
    assert_eq!(report.json["subscriptionFeeTotalUsd"], "20");
    assert_eq!(
        report.json["subscriptionFees"][0]["revision"]["accountId"],
        json!(account)
    );
    Ok(())
}
