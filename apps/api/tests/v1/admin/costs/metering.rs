use patina_store::{
    costs::ModelCallId,
    ledger::{Outcome, provider::authorize},
    test_support::provider::pending as pending_decision,
};

use super::*;

#[tokio::test]
async fn admin_costs_run_and_period_pin_call_prices_and_count_unknowns() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let model = format!("calls-{}", Uuid::now_v7());
    let initial = admin(
        &router,
        "POST",
        PRICES,
        Some(prices(&model, "2024-01-01T00:00:00Z", "6")),
    )
    .await?;
    assert_eq!(initial.status, StatusCode::CREATED, "{}", initial.json);
    let (run, key) = claim_with_key(&fixture).await?;
    let first = seed_model_call(&fixture.pool, run, &model, false).await?;
    let revised = admin(
        &router,
        "POST",
        PRICES,
        Some(prices(&model, "2025-01-01T00:00:00Z", "10")),
    )
    .await?;
    assert_eq!(revised.status, StatusCode::CREATED, "{}", revised.json);
    let second = seed_model_call(&fixture.pool, run, &model, false).await?;
    let unpriced = seed_model_call(&fixture.pool, run, "unpriced-model", false).await?;
    let incomplete = seed_model_call(&fixture.pool, run, &model, false).await?;
    let pending = seed_model_call(&fixture.pool, run, &model, false).await?;

    let usage = ModelCallUsage {
        input_tokens: Some(100),
        cache_read_tokens: Some(20),
        cache_write_tokens: Some(10),
        output_tokens: Some(30),
        reasoning_tokens: Some(5),
    };
    for call in [first, second, unpriced] {
        finish_model_call(&fixture.pool, call, &usage).await?;
    }
    finish_model_call(&fixture.pool, first, &ModelCallUsage::default()).await?;
    finish_model_call(
        &fixture.pool,
        incomplete,
        &ModelCallUsage {
            reasoning_tokens: None,
            ..usage
        },
    )
    .await?;
    let path = format!("/admin/v1/costs/runs/{}", run.run_id.0);
    let response = admin(&router, "GET", &path, None).await?;
    assert_eq!(response.status, StatusCode::OK, "{}", response.json);
    let calls = response.json["calls"]
        .as_array()
        .ok_or("expected model calls")?;
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[0]["priceRevisionId"], initial.json["id"]);
    assert_eq!(calls[0]["priceSource"], "operator");
    assert_eq!(calls[0]["costUsd"], "0.00038");
    assert_eq!(calls[1]["priceRevisionId"], revised.json["id"]);
    assert_eq!(calls[1]["costUsd"], "0.00048");
    assert_eq!(calls[1]["credentialId"], json!(key));
    assert_eq!(calls[2]["status"], "unknown_price");
    assert!(calls[2]["costUsd"].is_null());
    assert_eq!(calls[3]["status"], "unknown_usage");
    assert!(calls[3]["costUsd"].is_null());
    assert_eq!(calls[4]["status"], "awaiting_usage");
    assert_eq!(
        response.json["totals"],
        json!({
            "runs": 1, "subscriptionRuns": 0, "subscriptionEstimateUsd": "0",
            "afterFirstCache": {"readTokens":60,"inputTokens":300,"share":0.2,"measuredCalls":3,"eligibleCalls":4},
            "subscriptionUnpricedCalls": 0, "inputTokens": 400, "outputTokens": 120, "cacheReadTokens": 80,
            "knownTokenCostUsd": "0.00086", "modelCalls": 5, "pricedCalls": 2,
            "operatorTokenCostUsd": "0.00086", "catalogTokenCostUsd": null,
            "subscriptionCalls": 0, "unknownPriceCalls": 1, "unknownUsageCalls": 1,
            "awaitingUsageCalls": 1, "webSearchRequests": 0, "webSearchCostUsd": "0",
        })
    );
    assert_period_totals(&router, &fixture, &response.json["totals"], calls).await?;
    finish_and_check_fence(&router, &fixture, run, pending, &path).await
}

#[tokio::test]
async fn admin_costs_catalog_fallback_is_pinned_before_an_operator_revision() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let (run, _) = claim_with_key(&fixture).await?;
    let model = "gpt-4o-2024-05-13";
    let catalog_call = seed_model_call(&fixture.pool, run, model, false).await?;
    let effective_from: chrono::DateTime<Utc> = query_scalar("SELECT clock_timestamp()")
        .fetch_one(&fixture.pool)
        .await?;
    let revision = admin(
        &router,
        "POST",
        PRICES,
        Some(prices(model, &effective_from.to_rfc3339(), "6")),
    )
    .await?;
    assert_eq!(revision.status, StatusCode::CREATED, "{}", revision.json);
    let revision_id: Uuid = revision.id("id").parse()?;
    assert_catalog_calls(&fixture, &router, run, model, catalog_call, revision_id).await
}

async fn assert_catalog_calls(
    fixture: &Fixture,
    router: &Router,
    run: RunFence,
    model: &str,
    catalog_call: ModelCallId,
    revision_id: Uuid,
) -> TestResult {
    let operator_call = seed_model_call(&fixture.pool, run, model, false).await?;
    let unknown_call = seed_model_call(&fixture.pool, run, "gpt-4o-2099-01-01", false).await?;
    let usage = ModelCallUsage {
        input_tokens: Some(100),
        cache_read_tokens: Some(20),
        cache_write_tokens: Some(10),
        output_tokens: Some(30),
        reasoning_tokens: Some(5),
    };
    for call in [catalog_call, operator_call, unknown_call] {
        finish_model_call(&fixture.pool, call, &usage).await?;
    }
    let path = format!("/admin/v1/costs/runs/{}", run.run_id.0);
    let response = admin(router, "GET", &path, None).await?;
    assert_eq!(response.status, StatusCode::OK, "{}", response.json);
    let calls = response.json["calls"]
        .as_array()
        .ok_or("expected model calls")?;
    assert_eq!(calls[0]["priceSource"], "catalog");
    assert!(calls[0]["priceRevisionId"].is_null());
    assert_eq!(calls[0]["costUsd"], "0.000525");
    assert_eq!(calls[1]["priceSource"], "operator");
    assert_eq!(calls[1]["priceRevisionId"], json!(revision_id));
    assert_eq!(calls[1]["costUsd"], "0.00038");
    assert_eq!(calls[2]["status"], "unknown_price");
    assert!(calls[2]["priceSource"].is_null());
    assert!(calls[2]["costUsd"].is_null());
    let totals = &response.json["totals"];
    assert_eq!(totals["catalogTokenCostUsd"], "0.000525");
    assert_eq!(totals["operatorTokenCostUsd"], "0.00038");
    assert_eq!(totals["knownTokenCostUsd"], "0.000905");
    assert_eq!(totals["unknownPriceCalls"], 1);
    assert_period_totals(router, fixture, totals, calls).await
}

async fn assert_period_totals(
    router: &Router,
    fixture: &Fixture,
    expected: &Value,
    calls: &[Value],
) -> TestResult {
    let started = calls[0]["startedAt"].as_str().ok_or("missing start time")?;
    let day = chrono::DateTime::parse_from_rfc3339(started)?.date_naive();
    let after = day.checked_add_days(Days::new(2)).ok_or("date overflow")?;
    for period in ["day", "month"] {
        let path = format!(
            "/admin/v1/costs/report?from={day}&to={after}&period={period}&applicationId={}",
            fixture.app
        );
        let report = admin(router, "GET", &path, None).await?;
        assert_eq!(report.status, StatusCode::OK, "{}", report.json);
        assert_eq!(&report.json["totals"], expected);
        assert_eq!(report.json["subscriptionFeeTotalUsd"], "0");
        assert_eq!(report.json["groups"][0]["profileId"], fixture.profile);
        let scoped = format!("{path}&profileId={}", fixture.profile);
        assert_eq!(
            &admin(router, "GET", &scoped, None).await?.json["totals"],
            expected
        );
        let other = format!("{path}&profileId=other-profile");
        assert_eq!(
            admin(router, "GET", &other, None).await?.json["totals"]["runs"],
            0
        );
        let top = other.replace("/report?", "/top-runs?");
        assert_eq!(
            admin(router, "GET", &top, None).await?.json["runs"],
            json!([])
        );
        let groups = report.json["groups"].as_array().ok_or("expected groups")?;
        assert!(
            groups
                .iter()
                .all(|group| group["applicationId"] == json!(fixture.app))
        );
    }
    Ok(())
}

async fn finish_and_check_fence(
    router: &Router,
    fixture: &Fixture,
    run: RunFence,
    pending: ModelCallId,
    path: &str,
) -> TestResult {
    let decision = pending_decision(&fixture.pool, run, request(run, 1)).await?;
    assert_eq!(
        finish_run(
            &fixture.pool,
            run,
            Finished::Succeeded(RunResult::Text {
                text: "done".into(),
                citations: Vec::new(),
            })
        )
        .await?,
        FinishState::Finished
    );
    assert!(matches!(
        authorize(&fixture.pool, &decision).await?,
        Outcome::FenceLost
    ));
    let response = admin(router, "GET", path, None).await?;
    assert_eq!(response.json["totals"]["awaitingUsageCalls"], 0);
    assert_eq!(response.json["totals"]["unknownUsageCalls"], 2);
    finish_model_call(
        &fixture.pool,
        pending,
        &ModelCallUsage {
            input_tokens: Some(1),
            cache_read_tokens: Some(0),
            cache_write_tokens: Some(0),
            output_tokens: Some(1),
            reasoning_tokens: Some(0),
        },
    )
    .await?;
    let settled = admin(router, "GET", path, None).await?;
    assert_eq!(settled.json["totals"]["knownTokenCostUsd"], "0.000872");
    assert_eq!(settled.json["totals"]["unknownUsageCalls"], 1);
    Ok(())
}
