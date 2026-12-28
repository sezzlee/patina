// file-length-exemption: Cost reports and price revisions share fixtures that pin the price of each model call.
use std::time::Duration;

use axum::{
    Router,
    http::{Request, StatusCode},
};
use chrono::{Datelike as _, Days, NaiveDate, Utc};
use patina_api::router_with_admin;
use patina_contracts::{ApplicationId, admin::ModelCallUsage, v1::RunResult};
use patina_store::{
    costs::{
        ModelCall, ModelCallId, WebSearchUsage, finish_model_call,
        finish_model_call_with_web_search, start_model_call,
    },
    execution::{FinishState, Finished, RunFence, WorkerRegistration, claim_run, finish_run},
};
use serde_json::{Value, json};
use sqlx::{query, query_scalar};
use uuid::Uuid;

use super::super::{Fixture, Reply, TestResult, call, prompt};
use super::{ADMIN_KEY, ADMIN_UNAUTHENTICATED};

const PRICES: &str = "/admin/v1/costs/prices";
const FEES: &str = "/admin/v1/costs/subscription-fees";

async fn report_usage(fixture: &Fixture, key: &str, body: Value) -> TestResult<Reply> {
    call(
        &fixture.router,
        fixture
            .request("POST", "/v1/usage")
            .header("idempotency-key", key),
        Some(body),
    )
    .await
}

#[tokio::test]
async fn reported_usage_validates_replays_and_checks_application_ownership() -> TestResult {
    let fixture = Fixture::new().await?;
    let body = json!({"service":"serper", "quantity":2, "unit":"request", "costUsd":"0.005"});
    for (field, invalid) in [
        ("service", json!("Serper")),
        ("quantity", json!(0)),
        ("unit", json!("per request")),
        ("costUsd", json!("-0.005")),
        ("costUsd", json!("1e-8")),
        ("costUsd", json!("1000000")),
        (
            "occurredAt",
            json!(Utc::now() + chrono::Duration::hours(25)),
        ),
        ("occurredAt", json!(Utc::now() - chrono::Duration::days(31))),
    ] {
        let mut request = body.clone();
        request[field] = invalid;
        let reply = report_usage(&fixture, "usage", request).await?;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{}", reply.json);
        assert_eq!(reply.json["code"], "invalid_request");
        assert_eq!(
            reply.json["message"],
            format!("The request is not valid: {field}.")
        );
    }

    let (first, second) = tokio::join!(
        report_usage(&fixture, "usage", body.clone()),
        report_usage(&fixture, "usage", body.clone()),
    );
    let (first, second) = (first?, second?);
    let mut statuses = [first.status, second.status];
    statuses.sort();
    assert_eq!(statuses, [StatusCode::OK, StatusCode::CREATED]);
    assert_eq!(first.json, second.json);
    assert_eq!(first.json["costUsd"], "0.005");
    assert_eq!(first.json["occurredAt"], first.json["createdAt"]);
    assert_eq!(Uuid::parse_str(first.id("id"))?.get_version_num(), 7);

    let mut changed = body.clone();
    changed["quantity"] = json!(3);
    let conflict = report_usage(&fixture, "usage", changed).await?;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(conflict.json["code"], "idempotency_conflict");

    let other = Fixture::new().await?;
    let session = other.new_session().await?;
    let run = other
        .submit(session.id("id"), "run", "", prompt("hello"))
        .await?;
    assert_eq!(run.status, StatusCode::ACCEPTED, "{}", run.json);
    let same_key = report_usage(&other, "usage", body.clone()).await?;
    assert_eq!(same_key.status, StatusCode::CREATED);
    assert_ne!(same_key.id("id"), first.id("id"));
    for (field, id) in [("runId", run.id("runId")), ("sessionId", session.id("id"))] {
        let mut linked = body.clone();
        linked[field] = json!(id);
        let missing = report_usage(&fixture, "foreign", linked).await?;
        assert_eq!(missing.status, StatusCode::NOT_FOUND, "{}", missing.json);
        assert_eq!(missing.json["code"], "not_found");
    }
    Ok(())
}

#[tokio::test]
async fn reported_usage_survives_session_deletion_without_links_or_tags() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let session_id = session.id("id");
    let queued = fixture
        .submit(session_id, "run", "", prompt("hello"))
        .await?;
    assert_eq!(queued.status, StatusCode::ACCEPTED);
    let run_id = queued.id("runId");
    let mut body = json!({"service":"serper","quantity":2,"unit":"request","costUsd":"0.005",
        "feature":"research","runId":run_id,"sessionId":session_id,"tags":{"search_id":"secret"}});
    let usage = report_usage(&fixture, "usage", body.clone()).await?;
    assert_eq!(usage.status, StatusCode::CREATED, "{}", usage.json);
    body.as_object_mut()
        .ok_or("usage object")?
        .remove("sessionId");
    assert_eq!(
        report_usage(&fixture, "run-only", body.clone())
            .await?
            .status,
        StatusCode::CREATED
    );
    let cancel = call(
        &fixture.router,
        fixture.request("POST", &format!("/v1/runs/{run_id}/cancel")),
        None,
    )
    .await?;
    assert_eq!(cancel.status, StatusCode::ACCEPTED);
    let deleted = call(
        &fixture.router,
        fixture.request("DELETE", &format!("/v1/sessions/{session_id}")),
        None,
    )
    .await?;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    let mut session_only = body.clone();
    session_only["sessionId"] = json!(session_id);
    session_only
        .as_object_mut()
        .ok_or("usage object")?
        .remove("runId");
    assert_eq!(
        report_usage(&fixture, "pending", session_only.clone())
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    while patina_store::retention::delete_pending_session_batch(
        &fixture.pool,
        Some(ApplicationId(fixture.app)),
        20,
        100,
    )
    .await?
    {}
    for (key, linked) in [("deleted", session_only), ("missing", body)] {
        let refused = report_usage(&fixture, key, linked).await?;
        assert_eq!(refused.status, StatusCode::NOT_FOUND);
        assert_eq!(refused.json["code"], "not_found");
    }
    let rows: i64 = query_scalar(
        "SELECT count(*) FROM operator_reported_usage
         WHERE application_id = $1 AND run_id IS NULL AND session_id IS NULL AND tags IS NULL
           AND cost_usd = 0.005 AND quantity = 2 AND unit = 'request' AND service = 'serper'
           AND feature = 'research' AND occurred_at = created_at",
    )
    .bind(fixture.app)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(rows, 2);
    let day = Utc::now().date_naive();
    let from = day.checked_sub_days(Days::new(1)).ok_or("date underflow")?;
    let to = day.checked_add_days(Days::new(1)).ok_or("date overflow")?;
    let path = format!(
        "/admin/v1/costs/report?from={from}&to={to}&period=day&applicationId={}",
        fixture.app
    );
    assert_eq!(
        admin(&router(&fixture), "GET", &path, None).await?.json["reportedUsageTotalUsd"],
        "0.01"
    );
    Ok(())
}

#[tokio::test]
async fn reported_usage_is_grouped_separately_from_model_costs() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let (run, _) = claim_with_key(&fixture).await?;
    // The fallback test temporarily overrides the price of gpt-4o-2024-05-13.
    let call = start(&fixture, run, "gpt-4o", false).await?;
    finish_model_call(
        &fixture.pool,
        call,
        &ModelCallUsage {
            input_tokens: Some(100),
            cache_read_tokens: Some(0),
            cache_write_tokens: Some(0),
            output_tokens: Some(10),
            reasoning_tokens: Some(0),
        },
    )
    .await?;

    let run_path = format!("/admin/v1/costs/runs/{}", run.run_id.0);
    let model_costs = admin(&router, "GET", &run_path, None).await?.json["totals"].clone();
    assert_eq!(model_costs["pricedCalls"], 1);

    let mut linked = None;
    for (key, feature, service, cost_usd) in [
        ("search", "research", "serper", "0.01"),
        ("scrape", "research", "firecrawl", "0.002"),
        ("summarize", "summaries", "serper", "0.003"),
    ] {
        let mut body = json!({
            "feature": feature, "service": service, "unit": "request", "quantity": 1,
            "costUsd": cost_usd, "tags": {"search_id": "srch_1"}
        });
        if key == "search" {
            body["runId"] = json!(run.run_id);
        }
        let reply = report_usage(&fixture, key, body).await?;
        assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.json);
        if key == "search" {
            linked = Some(reply.json);
        }
    }
    let run_report = admin(&router, "GET", &run_path, None).await?;
    assert_eq!(
        run_report.json["reportedUsage"],
        json!([linked.ok_or("missing linked usage")?])
    );
    assert_eq!(run_report.json["totals"], model_costs);

    let day = Utc::now().date_naive();
    let from = day.checked_sub_days(Days::new(1)).ok_or("date underflow")?;
    let to = day.checked_add_days(Days::new(1)).ok_or("date overflow")?;
    let path = format!(
        "/admin/v1/costs/report?from={from}&to={to}&period=day&applicationId={}",
        fixture.app
    );
    let report = admin(&router, "GET", &path, None).await?;
    assert_eq!(report.status, StatusCode::OK, "{}", report.json);
    assert_eq!(report.json["totals"], model_costs);
    assert_eq!(report.json["reportedUsageTotalUsd"], "0.015");
    let groups = report.json["reportedUsageGroups"]
        .as_array()
        .ok_or("missing usage groups")?;
    assert_eq!(groups.len(), 3);
    for (feature, service, cost_usd) in [
        ("research", "firecrawl", "0.002"),
        ("research", "serper", "0.01"),
        ("summaries", "serper", "0.003"),
    ] {
        assert!(groups.iter().any(|group| {
            group["feature"] == feature
                && group["service"] == service
                && group["costUsd"] == cost_usd
                && group["applicationId"] == json!(fixture.app)
        }));
    }
    let narrowed = admin(
        &router,
        "GET",
        &format!("{path}&feature=research&service=serper"),
        None,
    )
    .await?;
    assert_eq!(narrowed.status, StatusCode::OK, "{}", narrowed.json);
    assert_eq!(narrowed.json["reportedUsageTotalUsd"], "0.01");
    assert_eq!(
        narrowed.json["reportedUsageGroups"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
    assert_eq!(narrowed.json["totals"]["modelCalls"], 0);
    Ok(())
}

fn router(fixture: &Fixture) -> Router {
    router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    )
}

async fn admin(
    router: &Router,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> TestResult<Reply> {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {ADMIN_KEY}"));
    let response = call(router, request, body).await?;
    assert_eq!(response.headers["cache-control"], "no-store");
    Ok(response)
}

fn prices(model: &str, effective_from: &str, output: &str) -> Value {
    json!({
        "provider": "openai", "model": model, "effectiveFrom": effective_from,
        "usdPerMillion": {
            "uncachedInput": "2", "cacheRead": "0.5", "cacheWrite": "4",
            "output": output, "reasoning": "8",
        }
    })
}

#[tokio::test]
async fn model_catalog_joins_discovery_and_effective_prices() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    let name = format!("catalog-{}", Uuid::now_v7());
    let alias = "gpt-4o-2024-08-06";
    let models = json!([
        {"id": "gpt-5.4", "displayName": null, "efforts": []},
        {"id": alias, "displayName": null, "efforts": []},
        {"id": "unknown-model", "displayName": null, "efforts": []}
    ]);
    query(
        "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, updated_at, models)
         VALUES ($1, 'openai', decode('42', 'hex'), 'fixture', 'fixture', now(), $2)",
    )
    .bind(&name)
    .bind(&models)
    .execute(&fixture.pool)
    .await?;
    query("INSERT INTO subscription_account (name, provider, models) VALUES ($1, 'chatgpt', $2)")
        .bind(&name)
        .bind(&models)
        .execute(&fixture.pool)
        .await?;
    let path = format!("/admin/v1/models?credentialRef=apikey:{name}");
    assert_eq!(
        call(&router, Request::get(&path), None).await?.status,
        StatusCode::UNAUTHORIZED
    );
    let missing_path = format!("/admin/v1/models?credentialRef=apikey:missing-{name}");
    let missing = admin(&router, "GET", &missing_path, None).await?;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(missing.json["code"], "not_found");
    let before = admin(&router, "GET", &path, None).await?;
    assert_eq!(before.status, StatusCode::OK, "{}", before.json);
    assert_eq!(
        before.json["models"],
        json!([
            {
                "id": "gpt-5.4", "displayName": "GPT-5.4", "contextWindow": 1_050_000,
                "maxOutputTokens": 128_000, "reasoningEfforts": ["none", "low", "medium", "high", "xhigh"],
                "imageInput": true, "catalogMatch": "exact", "contextSource":"catalog", "thinkingSupported":true,
                "pricing": {"inputPerMTok": 2.5, "outputPerMTok": 15.0, "cachedInputPerMTok": 0.25, "source": "catalog"}
            },
            {
                "id": alias, "displayName": "GPT-4o", "contextWindow": 128_000,
                "maxOutputTokens": 16_384, "reasoningEfforts": [], "imageInput": true, "catalogMatch": "mapped",
                "contextSource":"catalog","thinkingSupported":false,"thinkingMode":"disabled",
                "pricing": {"inputPerMTok": 2.5, "outputPerMTok": 10.0, "cachedInputPerMTok": 1.25, "source": "catalog"}
            },
            {"id": "unknown-model", "catalogMatch": "none", "contextWindow":128_000,"contextSource":"estimate",
             "warnings":["context_unknown","thinking_unknown","price_missing"]}
        ])
    );
    let sub_path = format!("/admin/v1/models?credentialRef=chatgpt:{name}");
    let subscription = admin(&router, "GET", &sub_path, None).await?;
    assert_eq!(subscription.status, StatusCode::OK, "{}", subscription.json);
    assert_eq!(subscription.json["models"][0], before.json["models"][0]);
    assert_eq!(
        subscription.json["models"][2]["warnings"],
        json!(["context_unknown", "thinking_unknown"])
    );

    let mut price_ids = Vec::new();
    for (effective_from, output) in [
        (Utc::now(), "77"),
        (Utc::now() + chrono::Duration::days(1), "99"),
    ] {
        let price = admin(
            &router,
            "POST",
            PRICES,
            Some(prices(alias, &effective_from.to_rfc3339(), output)),
        )
        .await?;
        assert_eq!(price.status, StatusCode::CREATED, "{}", price.json);
        price_ids.push(Uuid::parse_str(price.id("id"))?);
    }
    let after = admin(&router, "GET", &path, None).await;
    query("DELETE FROM operator_model_price WHERE id = ANY($1)")
        .bind(&price_ids)
        .execute(&fixture.pool)
        .await?;
    let after = after?;
    assert_eq!(after.status, StatusCode::OK, "{}", after.json);
    assert_eq!(
        after.json["models"][1]["pricing"],
        json!({
            "inputPerMTok": 2.0, "outputPerMTok": 77.0, "cachedInputPerMTok": 0.5, "source": "operator"
        })
    );
    Ok(())
}

#[tokio::test]
async fn model_catalog_prefers_the_efforts_the_provider_reported_over_the_bundled_catalog()
-> TestResult {
    let fixture = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    let name = format!("efforts-{}", Uuid::now_v7());
    let models = json!([
        {"id": "gpt-5.4", "displayName": null, "efforts": ["low", "ultra"],
         "capabilities":{"contextWindow":272_000,"maxContextWindow":872_000}},
        {"id": "unknown-model", "displayName": null, "efforts": ["none", "high"],
         "capabilities":{"contextWindow":500_000,"thinkingSupported":true}},
        {"id": "another-unknown", "displayName": null, "efforts": ["ultra"]}
    ]);
    query("INSERT INTO subscription_account (name, provider, models, models_refreshed_at) VALUES ($1, 'chatgpt', $2, '2026-01-01T00:00:00Z')")
        .bind(&name)
        .bind(&models)
        .execute(&fixture.pool)
        .await?;

    let path = format!("/admin/v1/models?credentialRef=chatgpt:{name}");
    let listed = admin(&router, "GET", &format!("{path}&modelId=removed"), None).await?;

    assert_eq!(listed.status, StatusCode::OK, "{}", listed.json);
    assert_eq!(listed.json["modelsRefreshedAt"], "2026-01-01T00:00:00.000Z");
    assert_eq!(listed.json["models"][0]["contextWindow"], 272_000);
    assert_eq!(listed.json["models"][1]["contextSource"], "provider");
    assert_eq!(listed.json["models"][1]["contextWindow"], 500_000);
    assert!(listed.json["models"][1].get("pricing").is_none());
    assert_eq!(
        listed.json["resolvedModel"]["warnings"],
        json!(["context_unknown", "thinking_unknown", "model_not_listed"])
    );
    let efforts: Vec<_> = listed.json["models"]
        .as_array()
        .ok_or("models is not a list")?
        .iter()
        .map(|model| model.get("reasoningEfforts").cloned())
        .collect();
    assert_eq!(
        efforts,
        [Some(json!(["low"])), Some(json!(["none", "high"])), None,]
    );
    Ok(())
}

#[tokio::test]
async fn admin_costs_price_revisions_are_admin_only_and_append_only() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let model = format!("prices-{}", Uuid::now_v7());
    let first = prices(&model, "2024-01-01T00:00:00Z", "6");
    call(
        &router,
        fixture.request("POST", PRICES),
        Some(first.clone()),
    )
    .await?
    .assert_error(
        StatusCode::UNAUTHORIZED,
        "unauthenticated",
        ADMIN_UNAUTHENTICATED,
    );
    let created = admin(&router, "POST", PRICES, Some(first.clone())).await?;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.json);
    assert_eq!(created.json["usdPerMillion"], first["usdPerMillion"]);
    let mut invalid = first.clone();
    invalid["usdPerMillion"]["output"] = json!("0.0000000001");
    assert_eq!(
        admin(&router, "POST", PRICES, Some(invalid)).await?.status,
        StatusCode::BAD_REQUEST
    );
    let mut duplicate = first;
    duplicate["usdPerMillion"]["output"] = json!("1");
    assert_eq!(
        admin(&router, "POST", PRICES, Some(duplicate))
            .await?
            .status,
        StatusCode::CONFLICT
    );
    let next = prices(&model, "2025-01-01T00:00:00Z", "10");
    assert_eq!(
        admin(&router, "POST", PRICES, Some(next)).await?.status,
        StatusCode::CREATED
    );
    let listed = admin(
        &router,
        "GET",
        &format!("{PRICES}?model={model}&provider=openai"),
        None,
    )
    .await?;
    assert_eq!(listed.status, StatusCode::OK);
    assert_eq!(
        listed.json["revisions"]
            .as_array()
            .ok_or("expected revisions")?
            .len(),
        2
    );
    assert_eq!(listed.json["revisions"][0]["usdPerMillion"]["output"], "10");
    assert_eq!(listed.json["revisions"][1], created.json);
    Ok(())
}

async fn claim_with_key(fixture: &Fixture) -> TestResult<(RunFence, Uuid)> {
    let name = format!("cost-{}", Uuid::now_v7());
    let key: Uuid = query_scalar(
        "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, updated_at)
         VALUES ($1, 'openai', decode('42', 'hex'), 'fixture', 'fixture', now()) RETURNING id",
    )
    .bind(&name)
    .fetch_one(&fixture.pool)
    .await?;
    query("UPDATE profile_revision SET credential_ref = $2 WHERE profile_id = $1")
        .bind(&fixture.profile)
        .bind(format!("apikey:{name}"))
        .execute(&fixture.pool)
        .await?;
    let session = fixture.new_session().await?;
    let submission = fixture
        .submit(session.id("id"), "costs", "", prompt("hello"))
        .await?;
    assert_eq!(
        submission.status,
        StatusCode::ACCEPTED,
        "{}",
        submission.json
    );
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("fixture".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let run = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        60_000,
        60_000,
    )
    .await?
    .ok_or("expected claimed run")?;
    Ok((run.fence, key))
}

async fn start(
    fixture: &Fixture,
    run: RunFence,
    model: &str,
    subscription: bool,
) -> TestResult<ModelCallId> {
    let ModelCall::Started(call) =
        start_model_call(&fixture.pool, run, model, subscription).await?
    else {
        return Err("expected model call".into());
    };
    Ok(call)
}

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
    let first = start(&fixture, run, &model, false).await?;
    let revised = admin(
        &router,
        "POST",
        PRICES,
        Some(prices(&model, "2025-01-01T00:00:00Z", "10")),
    )
    .await?;
    assert_eq!(revised.status, StatusCode::CREATED, "{}", revised.json);
    let second = start(&fixture, run, &model, false).await?;
    let unpriced = start(&fixture, run, "unpriced-model", false).await?;
    let incomplete = start(&fixture, run, &model, false).await?;
    let pending = start(&fixture, run, &model, false).await?;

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
    let catalog_call = start(&fixture, run, model, false).await?;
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
    let result =
        assert_catalog_calls(&fixture, &router, run, model, catalog_call, revision_id).await;

    // The price table is shared across applications. Leave this catalog alias
    // without a custom price so the next test run still exercises fallback.
    query("DELETE FROM operator_model_call WHERE application_id = $1 AND run_id = $2")
        .bind(fixture.app)
        .bind(run.run_id.0)
        .execute(&fixture.pool)
        .await?;
    query("DELETE FROM operator_model_price WHERE id = $1")
        .bind(revision_id)
        .execute(&fixture.pool)
        .await?;
    result
}

async fn assert_catalog_calls(
    fixture: &Fixture,
    router: &Router,
    run: RunFence,
    model: &str,
    catalog_call: ModelCallId,
    revision_id: Uuid,
) -> TestResult {
    let operator_call = start(fixture, run, model, false).await?;
    let unknown_call = start(fixture, run, "gpt-4o-2099-01-01", false).await?;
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
        start_model_call(&fixture.pool, run, "late", false).await?,
        ModelCall::FenceLost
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
        let call = start(&fixture, run, model, true).await?;
        finish_model_call(&fixture.pool, call, &usage).await?;
    }
    let incomplete = start(&fixture, run, "gpt-5.4", true).await?;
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
    let call = start(fixture, run, model, subscription).await?;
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

#[tokio::test]
async fn admin_costs_budgets_include_only_this_months_spend_and_budgeted_apps() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = router(&fixture);
    let path = format!("{}/{}", super::ADMIN_PATH, fixture.app);
    let request = Request::patch(path).header("authorization", format!("Bearer {ADMIN_KEY}"));
    let saved = call(&router, request, Some(json!({"monthlyBudgetUsd":"0.01"}))).await?;
    assert_eq!(saved.status, StatusCode::OK, "{}", saved.json);
    let (run, _) = claim_with_key(&fixture).await?;
    let month = Utc::now().date_naive().with_day(1).ok_or("month")?;
    let usage = json!({"service":"maps", "quantity":1, "unit":"request", "costUsd":"0.02"});
    assert_eq!(
        report_usage(&fixture, "now", usage.clone()).await?.status,
        StatusCode::CREATED
    );
    let previous = report_usage(&fixture, "previous", usage).await?;
    assert_eq!(previous.status, StatusCode::CREATED);
    // The previous month can be beyond the application's usage submission window.
    query("UPDATE operator_reported_usage SET occurred_at = ($3::date::timestamp AT TIME ZONE 'UTC') - interval '1 second'
           WHERE application_id = $1 AND id = $2")
        .bind(fixture.app)
        .bind(Uuid::parse_str(previous.id("id"))?)
        .bind(month)
        .execute(&fixture.pool).await?;

    let tokens = ModelCallUsage {
        input_tokens: Some(0),
        output_tokens: Some(1000),
        ..ModelCallUsage::default()
    };
    for subscription in [false, true] {
        let call = start(&fixture, run, "gpt-5.4", subscription).await?;
        finish_model_call(&fixture.pool, call, &tokens).await?;
    }
    let report = admin(&router, "GET", "/admin/v1/costs/budgets", None).await?;
    assert_eq!(report.status, StatusCode::OK, "{}", report.json);
    assert_eq!(report.json["month"], json!(month));
    let rows = report.json["budgets"].as_array().ok_or("budgets")?;
    let row = rows
        .iter()
        .find(|row| row["applicationId"] == json!(fixture.app))
        .ok_or("budget missing")?;
    assert_eq!(row["applicationName"], saved.json["name"]);
    assert_eq!(row["monthlyBudgetUsd"], "0.01");
    assert_eq!(row["spentUsd"], "0.035");
    assert!(
        rows.iter()
            .all(|row| row["applicationId"] != json!(other.app))
    );
    Ok(())
}

#[tokio::test]
async fn cache_report_filters_calls_but_warns_on_the_entire_finished_run() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let (run, _) = claim_with_key(&fixture).await?;
    let path = format!("/admin/v1/costs/runs/{}", run.run_id.0);
    for index in 0..5 {
        let (model, input, read) = if index == 0 {
            ("cold", 600, 0)
        } else {
            ("warm", 100, 80)
        };
        let call = start(&fixture, run, model, false).await?;
        finish_model_call(
            &fixture.pool,
            call,
            &ModelCallUsage {
                input_tokens: Some(input),
                cache_read_tokens: Some(read),
                ..Default::default()
            },
        )
        .await?;
    }
    let detail = admin(&router, "GET", &path, None).await?;
    assert_eq!(detail.json["cacheWarning"]["status"], "pending");
    assert_eq!(
        finish_run(&fixture.pool, run, Finished::Cancelled).await?,
        FinishState::Finished
    );
    let detail = admin(&router, "GET", &path, None).await?;
    let full = json!({"status":"low","inputTokens":1000,"readTokens":320,"share":0.32,"measuredCalls":5,"eligibleCalls":5});
    let after =
        json!({"inputTokens":400,"readTokens":320,"share":0.8,"measuredCalls":4,"eligibleCalls":4});
    assert_eq!(detail.json["cacheWarning"], full);
    assert_eq!(detail.json["totals"]["afterFirstCache"], after);
    query(
        "UPDATE operator_model_call SET started_at = started_at - interval '7 days'
           WHERE application_id = $1 AND run_id = $2 AND model = 'cold'",
    )
    .bind(fixture.app)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    let today = Utc::now().date_naive();
    for (from, filter) in [
        (today.pred_opt(), ""),
        (today.checked_sub_days(Days::new(9)), "&model=warm"),
    ] {
        let query = format!(
            "/admin/v1/costs/report?from={}&to={}&period=month&applicationId={}{}",
            from.ok_or("date underflow")?,
            today.succ_opt().ok_or("date overflow")?,
            fixture.app,
            filter
        );
        let report = admin(&router, "GET", &query, None).await?.json;
        assert_eq!(report["totals"]["inputTokens"], 400, "{report}");
        assert_eq!(report["totals"]["afterFirstCache"], after);
        assert_eq!(report["groups"][0]["totals"]["afterFirstCache"], after);
        assert_eq!(report["lowCacheRunCount"], 1);
        assert_eq!(
            report["lowCacheRuns"],
            json!([{"applicationId":fixture.app, "runId":run.run_id, "cacheWarning":full}])
        );
        let other = admin(&router, "GET", &format!("{query}&tenantId=other"), None)
            .await?
            .json;
        assert_eq!(other["lowCacheRunCount"], 0);
        assert_eq!(other["lowCacheRuns"], json!([]));
    }
    let session: Uuid =
        query_scalar("SELECT session_id FROM run WHERE application_id=$1 AND id=$2")
            .bind(fixture.app)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    let deleted = call(
        &fixture.router,
        fixture.request("DELETE", &format!("/v1/sessions/{session}")),
        None,
    )
    .await?;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    let filtered = format!(
        "/admin/v1/costs/report?from={}&to={}&period=day&applicationId={}",
        today.pred_opt().ok_or("date underflow")?,
        today.succ_opt().ok_or("date overflow")?,
        fixture.app
    );
    let report = admin(&router, "GET", &filtered, None).await?.json;
    assert_eq!(report["lowCacheRunCount"], 0);
    assert_eq!(report["lowCacheRuns"], json!([]));
    assert_eq!(report["totals"]["afterFirstCache"], after);
    Ok(())
}

#[tokio::test]
async fn cache_report_weights_physical_calls_and_bounds_the_list_without_capping_the_count()
-> TestResult {
    use patina_contracts::v1::{FailureCode, RunFailure};

    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let mut last = None;
    for i in 0..13 {
        let (run, _) = claim_with_key(&fixture).await?;
        let calls = match i {
            0 => 1,
            1 => 2,
            _ => 5,
        };
        for index in 0..calls {
            let call = start(&fixture, run, "fixture", false).await?;
            let (input, read) = match (i, index) {
                (1, 0) => (100, None),
                (1, 1) => (1100, Some(1100)),
                _ => (100, Some(0)),
            };
            finish_model_call(
                &fixture.pool,
                call,
                &ModelCallUsage {
                    input_tokens: Some(input),
                    cache_read_tokens: read,
                    ..Default::default()
                },
            )
            .await?;
        }
        let outcome = if i == 12 {
            Finished::Failed(RunFailure {
                code: FailureCode::ProviderError,
                message: "fixture".into(),
                reason: None,
            })
        } else {
            Finished::Succeeded(RunResult::Text {
                text: "done".into(),
                citations: Vec::new(),
            })
        };
        assert_eq!(
            finish_run(&fixture.pool, run, outcome).await?,
            FinishState::Finished
        );
        last = Some(run.run_id);
    }
    let last = last.ok_or("missing run")?;
    query(
        "UPDATE operator_model_call SET generation_id='same', transport_retries=ARRAY['429','503']
           WHERE application_id=$1 AND run_id=$2",
    )
    .bind(fixture.app)
    .bind(last.0)
    .execute(&fixture.pool)
    .await?;
    let day = Utc::now().date_naive();
    let path = format!(
        "/admin/v1/costs/report?from={}&to={}&period=day&applicationId={}",
        day.pred_opt().ok_or("date underflow")?,
        day.succ_opt().ok_or("date overflow")?,
        fixture.app
    );
    let report = admin(&router, "GET", &path, None).await?.json;
    assert_eq!(report["lowCacheRunCount"], 11, "{report}");
    assert_eq!(report["lowCacheRuns"].as_array().unwrap().len(), 10);
    assert_eq!(report["lowCacheRuns"][0]["runId"], json!(last));
    assert_eq!(
        report["lowCacheRuns"][0]["cacheWarning"]["eligibleCalls"],
        5
    );
    assert_eq!(
        report["totals"]["afterFirstCache"],
        json!({
            "inputTokens":5500,"readTokens":1100,"share":0.2,"measuredCalls":45,"eligibleCalls":45
        })
    );
    Ok(())
}
