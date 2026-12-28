use super::*;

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
        let call = seed_model_call(&fixture.pool, run, model, false).await?;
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
            let call = seed_model_call(&fixture.pool, run, "fixture", false).await?;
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
