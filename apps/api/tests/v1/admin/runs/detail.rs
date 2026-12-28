use patina_contracts::{
    admin::ProviderFailureDetail,
    v1::{FailureCode, RunFailure},
};

use super::*;

#[tokio::test]
async fn provider_rejection_is_visible_only_in_admin_run_detail() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = submit_in_new_session(&fixture).await?;
    let fence = claim(&fixture, id).await?;
    let failure = RunFailure {
        code: FailureCode::ProviderError,
        message: "The model provider could not complete the request.".into(),
        reason: None,
    };
    let diagnostic = ProviderFailureDetail {
        provider: "openai".into(),
        model: "gpt-5.4-mini".into(),
        http_status: Some(400),
        error_type: Some("invalid_request_error".into()),
        error_code: Some("unsupported_value".into()),
        message: Some("Unsupported value: 'minimal'".into()),
    };
    let public_failure = json!(failure);
    assert_eq!(
        finish_run(
            &fixture.pool,
            fence,
            Finished::FailedWithProviderDetail(failure, Box::new(diagnostic.clone())),
        )
        .await?,
        FinishState::Finished
    );

    let path = format!("/admin/v1/runs/{id}");
    let response = call(&router, request("GET", &path), None).await?;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.json["providerDetail"], json!(diagnostic));

    let path = format!("/v1/runs/{id}");
    let response = call(&router, fixture.request("GET", &path), None).await?;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.json["failure"], public_failure);
    assert!(response.json.get("providerDetail").is_none());

    let event: Value = sqlx::query_scalar(
        "SELECT payload FROM run_event WHERE application_id = $1 AND run_id = $2 AND type = 'run.failed'",
    )
    .bind(fixture.app)
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(event, json!({ "failure": public_failure }));
    Ok(())
}

#[tokio::test]
async fn run_detail_shows_full_failure_content_timeline_attempt_and_cost() -> TestResult {
    let fixture = Fixture::new().await?;
    sqlx::query("WITH k AS (INSERT INTO provider_key(name,provider,hint,key_id,sealed_secret,updated_at) VALUES($1,'openai','test','test','fixture',now()) RETURNING name)
        UPDATE profile_revision SET credential_ref='apikey:'||k.name FROM k WHERE profile_id=$1").bind(&fixture.profile).execute(&fixture.pool).await?;
    let router = admin(&fixture);
    let id = submit_in_new_session(&fixture).await?;
    let fence = claim(&fixture, id).await?;
    let message = "failure detail ".repeat(25);
    assert_eq!(
        finish_run(
            &fixture.pool,
            fence,
            Finished::Failed(RunFailure {
                code: FailureCode::UnsupportedCapability,
                message: message.clone(),
                reason: None,
            }),
        )
        .await?,
        FinishState::Finished
    );
    query(
        "INSERT INTO operator_model_call (
            id, application_id, tenant_id, run_id, attempt_id, started_at, finished_at, provider, model,
            credential_kind, input_tokens, cache_read_tokens, output_tokens, cost_usd, catalog_prices
         )
         SELECT uuidv7(), r.application_id, $3, r.id, a.id, a.started_at, a.ended_at,
                'openai', 'fixture', 'api_key', 7, 2, 3, costs.usd,
                CASE WHEN costs.usd IS NOT NULL THEN '[{}]'::jsonb END
         FROM run r JOIN attempt a ON a.run_id = r.id
         CROSS JOIN (VALUES (0.005::numeric), (0.02::numeric)) costs(usd)
         WHERE r.application_id = $1 AND r.id = $2",
    ).bind(fixture.app).bind(id).bind(TENANT).execute(&fixture.pool).await?;
    let path = format!("{RUNS}/{id}");
    let reply = call(&router, request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    assert_eq!(reply.headers["cache-control"], "no-store");
    let detail = reply.json;
    assert_eq!(detail["id"], json!(id));
    assert!(
        detail["applicationName"]
            .as_str()
            .is_some_and(|name| name.starts_with("app-"))
    );
    assert_eq!(detail["profileRevision"], 1);
    assert_eq!(
        detail["credential"],
        json!({"kind":"apikey", "name":fixture.profile})
    );
    assert_eq!(detail["failureCode"], "unsupported_capability");
    assert_eq!(detail["failureMessage"], message);
    assert_eq!(detail["input"], prompt("private run input")["input"]);
    assert_eq!(detail["lastEventType"], "run.failed");
    assert!(detail["lastEventAt"].is_string());
    assert_eq!(detail["eventsPurged"], false);
    assert!(detail["deadlineAt"].is_string());
    assert!(detail["durationMs"].is_i64());
    assert_eq!(detail["attemptsCount"], 1);
    assert_eq!(detail["attempts"][0]["outcome"], "failed");
    assert!(detail["attempts"][0]["workerId"].is_string());
    assert!(detail["attempts"][0]["endedAt"].is_string());
    assert_eq!(
        chrono::DateTime::parse_from_rfc3339(
            detail["attempts"][0]["startedAt"]
                .as_str()
                .ok_or("missing attempt start")?
        )?,
        chrono::DateTime::parse_from_rfc3339(
            detail["startedAt"].as_str().ok_or("missing run start")?
        )?,
    );
    assert_eq!(detail["totalCostUsd"], "0.025");
    assert_eq!(detail["totalTokens"], 20);
    assert_eq!(detail["tokenTotals"]["cacheReadTokens"], 4);

    query("UPDATE operator_model_call SET cost_usd = NULL WHERE application_id = $1 AND run_id = $2 AND cost_usd = 0.005")
        .bind(fixture.app).bind(id).execute(&fixture.pool).await?;
    let list = list(&router, fixture.app, "").await?;
    let run = &list["runs"][0];
    assert_eq!(run["failureMessage"], &message[..240]);
    assert!(run["totalCostUsd"].is_null());

    let missing = call(
        &router,
        request("GET", &format!("{RUNS}/{}", Uuid::now_v7())),
        None,
    )
    .await?;
    missing.assert_error(StatusCode::NOT_FOUND, "not_found", "The run was not found.");
    Ok(())
}
