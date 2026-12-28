use super::*;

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
    let call = seed_model_call(&fixture.pool, run, "gpt-4o", false).await?;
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
        let call = seed_model_call(&fixture.pool, run, "gpt-5.4", subscription).await?;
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
