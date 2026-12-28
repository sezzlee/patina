// file-length-exemption: Run list, detail and cancellation tests follow the same submissions through the admin API.
use std::time::Duration;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, request::Builder},
};
use patina_api::router_with_admin;
use patina_contracts::{
    ApplicationId, RunId,
    admin::ProviderFailureDetail,
    v1::{FailureCode, RunFailure, RunResult},
};
use patina_store::{
    execution::{
        FinishState, Finished, RunFence, WorkerRegistration, append_run_event, finish_run,
    },
    test_support::claim_run,
};
use serde_json::{Value, json};
use sqlx::{query, query_scalar};
use tower::ServiceExt as _;
use uuid::Uuid;

use super::{ADMIN_KEY, ADMIN_UNAUTHENTICATED, Fixture, TestResult, call};
use crate::{ACTOR, TENANT, prompt};

const RUNS: &str = "/admin/v1/runs";

fn admin(fixture: &Fixture) -> Router {
    router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    )
}

fn request(method: &str, path: &str) -> Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {ADMIN_KEY}"))
}

pub(crate) async fn run_detail(fixture: &Fixture, id: &str) -> TestResult<Value> {
    let path = format!("{RUNS}/{id}");
    let reply = call(&admin(fixture), request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    Ok(reply.json)
}

fn cancel_path(id: Uuid) -> String {
    format!("{RUNS}/{id}/cancel")
}

async fn submit(fixture: &Fixture, session: &str, key: &str) -> TestResult<Uuid> {
    let reply = fixture
        .submit(session, key, "", prompt("private run input"))
        .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
    Ok(reply.id("runId").parse()?)
}

async fn submit_in_new_session(fixture: &Fixture) -> TestResult<Uuid> {
    let session = fixture.new_session().await?;
    submit(fixture, session.id("id"), "run").await
}

async fn list(router: &Router, app: Uuid, filters: &str) -> TestResult<Value> {
    let path = format!("{RUNS}?applicationId={app}{filters}");
    let reply = call(router, request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    Ok(reply.json)
}

fn ids(page: &Value) -> TestResult<Vec<Uuid>> {
    page["runs"]
        .as_array()
        .ok_or("missing runs array")?
        .iter()
        .map(|run| Ok(run["id"].as_str().ok_or("missing run ID")?.parse()?))
        .collect()
}

#[tokio::test]
async fn lists_descending_pages_across_inserts_and_applies_each_filter() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = admin(&fixture);
    let mut original = [
        submit_in_new_session(&fixture).await?,
        submit_in_new_session(&fixture).await?,
        submit_in_new_session(&fixture).await?,
    ];
    original.sort_unstable();
    let [oldest, middle, newest] = original;
    let foreign = submit_in_new_session(&other).await?;

    let first = list(&router, fixture.app, "&limit=2e0").await?;
    assert_eq!(ids(&first)?, [newest, middle]);
    assert_eq!(first["nextBefore"], json!(middle));

    tokio::time::sleep(Duration::from_millis(2)).await;
    let inserted = submit_in_new_session(&fixture).await?;
    assert!(inserted > newest);
    let second = list(
        &router,
        fixture.app,
        &format!("&sort=newest&limit=2&before={middle}"),
    )
    .await?;
    assert_eq!(ids(&second)?, [oldest]);
    assert!(second["nextBefore"].is_null());
    assert_eq!(
        ids(&list(&router, fixture.app, "").await?)?,
        [inserted, newest, middle, oldest]
    );
    assert_eq!(ids(&list(&router, other.app, "").await?)?, [foreign]);

    let cancelled = call(&router, request("POST", &cancel_path(middle)), None).await?;
    assert_eq!(cancelled.status, StatusCode::ACCEPTED);
    assert_eq!(
        ids(&list(&router, fixture.app, "&status=queued").await?)?,
        [inserted, newest, oldest]
    );
    assert_eq!(
        ids(&list(&router, fixture.app, "&status=cancelled").await?)?,
        [middle]
    );
    Ok(())
}

#[tokio::test]
async fn cost_sort_ranks_all_matching_runs_and_returns_one_page() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = admin(&fixture);
    query("UPDATE application SET max_active_runs = 8 WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let high = submit_in_new_session(&fixture).await?;
    let low = submit_in_new_session(&fixture).await?;
    let unknown = submit_in_new_session(&fixture).await?;
    let tied = submit_in_new_session(&fixture).await?;
    let no_calls = submit_in_new_session(&fixture).await?;
    let foreign = submit_in_new_session(&other).await?;
    for (owner, id, costs) in [
        (&fixture, high, vec![Some("6"), Some("4")]),
        (&fixture, low, vec![Some("2")]),
        (&fixture, unknown, vec![Some("100"), None]),
        (&fixture, tied, vec![Some("10")]),
        (&other, foreign, vec![Some("1000")]),
    ] {
        let fence = claim(owner, id).await?;
        query(
            "INSERT INTO operator_model_call (
                application_id, tenant_id, run_id, attempt_id, started_at, finished_at, provider,
                model, credential_kind, input_tokens, output_tokens, cost_usd, catalog_prices
             )
             SELECT $1, $4, a.run_id, a.id, a.started_at, a.started_at, 'openai', 'fixture',
                    'api_key', 1, 1, costs.usd::numeric, '[{}]'::jsonb
             FROM attempt a CROSS JOIN unnest($5::text[]) AS costs(usd)
             WHERE (a.run_id, a.fence) = ($2, $3)",
        )
        .bind(owner.app)
        .bind(id)
        .bind(fence.fence)
        .bind(TENANT)
        .bind(costs)
        .execute(&owner.pool)
        .await?;
    }

    let first = list(&router, fixture.app, "&sort=cost&limit=2").await?;
    let leaders = [high.max(tied), high.min(tied)];
    assert_eq!(ids(&first)?, leaders);
    assert!(first["nextBefore"].is_null());
    assert_eq!(first["runs"][0]["totalCostUsd"], "10");
    assert_eq!(first["runs"][1]["totalCostUsd"], "10");

    let all = list(&router, fixture.app, "&sort=cost").await?;
    assert_eq!(ids(&all)?, [leaders[0], leaders[1], low, no_calls, unknown]);
    assert_eq!(all["runs"][2]["totalCostUsd"], "2");
    assert_eq!(all["runs"][3]["totalCostUsd"], "0");
    assert!(all["runs"][4]["totalCostUsd"].is_null());
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "The same priced and estimated calls exercise both report endpoints and their filters"
)]
async fn admin_costs_top_runs_share_the_report_scope() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = admin(&fixture);
    let high = submit_in_new_session(&fixture).await?;
    let low = submit_in_new_session(&fixture).await?;
    let foreign = submit_in_new_session(&other).await?;
    let estimated = submit_in_new_session(&fixture).await?;
    for (owner, id, calls) in [
        (
            &fixture,
            high,
            json!([
                {"provider":"openai", "usd":"10", "started":"2020-01-02T00:00:00Z"},
                {"provider":"anthropic", "usd":"500", "started":"2020-01-03T00:00:00Z"}
            ]),
        ),
        (
            &fixture,
            low,
            json!([
                {"provider":"openai", "usd":"4", "started":"2020-01-02T01:00:00Z"},
                {"provider":"anthropic", "usd":"1", "started":"2020-01-02T02:00:00Z"},
                {"provider":"anthropic", "usd":"2", "started":"2020-01-02T03:00:00Z"}
            ]),
        ),
        (
            &other,
            foreign,
            json!([{"provider":"anthropic", "usd":"100", "started":"2020-01-02T00:00:00Z"}]),
        ),
        (
            &fixture,
            estimated,
            json!([{"provider":"openai", "estimate":"12", "started":"2020-01-02T00:00:00Z"}]),
        ),
    ] {
        let fence = claim(owner, id).await?;
        query(
            "INSERT INTO operator_model_call (
                application_id, tenant_id, run_id, attempt_id, started_at, finished_at, provider,
                 model, credential_kind, input_tokens, output_tokens, cost_usd, catalog_prices,
                 recovery_estimated_cost_usd
             )
             SELECT $1, $4, a.run_id, a.id, c.started,
                    CASE WHEN c.usd IS NOT NULL THEN c.started END, c.provider,
                    c.provider || '-fixture', 'api_key',
                    CASE WHEN c.usd IS NOT NULL THEN 1 END, CASE WHEN c.usd IS NOT NULL THEN 1 END,
                    c.usd, '[{}]'::jsonb, c.estimate
             FROM attempt a
             CROSS JOIN jsonb_to_recordset($5) AS c(provider text, usd numeric, started timestamptz, estimate numeric)
             WHERE (a.run_id, a.fence) = ($2, $3)",
        )
        .bind(owner.app)
        .bind(id)
        .bind(fence.fence)
        .bind(TENANT)
        .bind(calls)
        .execute(&owner.pool)
        .await?;
        if id == estimated {
            patina_store::execution::finish_run(
                &owner.pool,
                fence,
                patina_store::execution::Finished::Cancelled,
            )
            .await?;
        }
    }

    verify_trace_costs(&fixture, &router, high, estimated, foreign).await?;
    let filters = format!(
        "from=2020-01-02&to=2020-01-03&period=day&applicationId={}",
        fixture.app
    );
    let path = format!("/admin/v1/costs/top-runs?{filters}");
    let all = call(&router, request("GET", &path), None).await?;
    assert_eq!(all.status, StatusCode::OK, "{}", all.json);
    assert_eq!(all.headers["cache-control"], "no-store");
    assert_eq!(ids(&all.json)?, [estimated, high, low]);
    assert_eq!(all.json["runs"][0]["costUsd"], "12");
    assert_eq!(all.json["runs"][0]["model"], "openai-fixture");
    assert_eq!(all.json["runs"][0]["provider"], "openai");
    assert_eq!(all.json["runs"][1]["costUsd"], "10");
    assert_eq!(all.json["runs"][2]["costUsd"], "7");

    let provider = "&provider=anthropic";
    let filtered = call(&router, request("GET", &format!("{path}{provider}")), None).await?;
    assert_eq!(filtered.status, StatusCode::OK, "{}", filtered.json);
    assert_eq!(ids(&filtered.json)?, [low]);
    let run = &filtered.json["runs"][0];
    assert_eq!(run["applicationId"], json!(fixture.app));
    assert_eq!(run["provider"], "anthropic");
    assert_eq!(run["model"], "anthropic-fixture");
    assert_eq!(run["costUsd"], "3");

    let report = call(
        &router,
        request(
            "GET",
            &format!("/admin/v1/costs/report?{filters}{provider}"),
        ),
        None,
    )
    .await?;
    assert_eq!(report.status, StatusCode::OK, "{}", report.json);
    assert_eq!(report.json["totals"]["knownTokenCostUsd"], run["costUsd"]);

    let service = call(
        &router,
        request("GET", &format!("{path}&service=serper")),
        None,
    )
    .await?;
    assert_eq!(service.status, StatusCode::OK, "{}", service.json);
    assert_eq!(service.json["runs"], json!([]));
    Ok(())
}

#[tokio::test]
async fn validates_list_queries_and_protects_both_operator_routes() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let session = fixture.new_session().await?;
    let id = submit(&fixture, session.id("id"), "guard").await?;
    let cancel = cancel_path(id);
    for (method, path) in [
        ("GET", RUNS.to_owned()),
        ("POST", cancel),
        ("GET", format!("{RUNS}/{id}")),
        ("GET", format!("{RUNS}/{id}/events")),
        ("GET", format!("{RUNS}/{id}/events/page")),
    ] {
        let reply = call(&router, fixture.request(method, &path), None).await?;
        reply.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            ADMIN_UNAUTHENTICATED,
        );
    }

    for (query, field) in [
        ("sort=unknown", "sort"),
        ("before=bad-cursor", "before"),
        ("after=bad-cursor", "after"),
        ("sessionId=bad-id", "sessionId"),
        ("createdFrom=2026-01-02", "createdFrom"),
        ("createdTo=tomorrow", "createdTo"),
        ("applicationId=bad-id", "applicationId"),
        ("status=unknown", "status"),
        ("limit=0", "limit"),
        ("limit=101", "limit"),
        ("limit=1.5", "limit"),
        ("limit=1&limit=2", "limit"),
        ("unknown=1", "request"),
        (
            "before=bad&limit=0&status=bad&extra=1",
            "status, before, limit, request",
        ),
    ] {
        let reply = call(&router, request("GET", &format!("{RUNS}?{query}")), None).await?;
        reply.assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            &format!("The request is not valid: {field}."),
        );
    }
    for cursor in ["before", "after"] {
        let path = format!("{RUNS}?sort=cost&{cursor}={id}");
        call(&router, request("GET", &path), None)
            .await?
            .assert_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                &format!("The request is not valid: {cursor}."),
            );
    }
    let missing = call(&router, request("POST", &cancel_path(Uuid::now_v7())), None).await?;
    missing.assert_error(StatusCode::NOT_FOUND, "not_found", "The run was not found.");

    Ok(())
}

#[tokio::test]
async fn purged_admin_event_history_expires_only_a_cursor_that_missed_events() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = submit_in_new_session(&fixture).await?;
    let cancelled = call(&router, request("POST", &cancel_path(id)), None).await?;
    assert_eq!(cancelled.status, StatusCode::ACCEPTED);
    let path = format!("{RUNS}/{id}/events/page");
    let mut tx = fixture.pool.begin().await?;
    query("DELETE FROM run_event WHERE application_id = $1 AND run_id = $2")
        .bind(fixture.app)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    query(
        "UPDATE run SET events_purged_at = clock_timestamp() WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app)
    .bind(id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let detail = call(&router, request("GET", &format!("{RUNS}/{id}")), None).await?;
    assert_eq!(detail.json["eventsPurged"], true);
    assert_eq!(detail.json["lastEventSeq"], 2);
    assert!(detail.json["lastEventType"].is_null());
    assert!(detail.json["lastEventAt"].is_null());
    call(&router, request("GET", &format!("{path}?after=1")), None)
        .await?
        .assert_error(
            StatusCode::GONE,
            "cursor_expired",
            "The events of this run are no longer stored; read the run for its outcome.",
        );
    let caught_up = call(&router, request("GET", &format!("{path}?after=2")), None).await?;
    assert_eq!(caught_up.json, json!({"events": [], "nextAfter": null}));
    Ok(())
}

#[tokio::test]
async fn returns_only_projected_metadata_and_usage() -> TestResult {
    let fixture = Fixture::with_profile("patina", "agent", Some(1000)).await?;
    sqlx::query("WITH k AS (INSERT INTO provider_key(name,provider,hint,key_id,sealed_secret,updated_at) VALUES($1,'openai','test','test','fixture',now()) RETURNING name)
        UPDATE profile_revision SET credential_ref='apikey:'||k.name FROM k WHERE profile_id=$1").bind(&fixture.profile).execute(&fixture.pool).await?;
    let router = admin(&fixture);
    let session = fixture.new_session().await?;
    let session = session.id("id");
    let id = submit(&fixture, session, "projection").await?;
    let observation = json!({
        "source": { "adapterId": "fixture", "protocolRevision": "1" },
        "basis": "run_cumulative", "epoch": 0, "finality": "interim",
        "type": "measured", "coverage": "partial",
        "inputTotalTokens": 11, "inputUncachedTokens": 7, "cacheReadTokens": 4,
        "cacheWriteTokens": null, "outputTotalTokens": 3, "reasoningTokens": null
    });
    let mut stored = observation.clone();
    stored["rawAttemptPayload"] = json!("private attempt payload");
    query(
        "UPDATE run SET input_tokens = 11, output_tokens = 3, usage_observation = $3,
                        created_at = '2026-01-02 03:04:05.006+00',
                        updated_at = '2026-01-02 03:04:06.007+00'
         WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app)
    .bind(id)
    .bind(stored)
    .execute(&fixture.pool)
    .await?;
    let page = list(&router, fixture.app, "").await?;
    assert_eq!(
        page,
        json!({
            "runs": [{
                "executionPolicyVersion":"root-ledger-v2",
                "id": id, "applicationId": fixture.app, "sessionId": session,
                "tenantId": TENANT, "actorId": ACTOR, "profileId": fixture.profile,
                "profileRevision": 1, "credential": { "kind": "apikey", "name": fixture.profile },
                "status": "queued", "model": "fixture", "deadlineMs": 1000, "deadlineAt": null,
                "pendingInputs": [], "waitReason": null,
                "failureCode": null, "failureMessage": null, "attention": null,
                "attemptsCount": 0, "totalCostUsd": "0", "totalTokens": 14, "durationMs": null,
                "usage": { "inputTokens": 11, "outputTokens": 3, "observation": observation },
                "createdAt": "2026-01-02T03:04:05.006Z", "updatedAt": "2026-01-02T03:04:06.007Z",
                "startedAt": null, "finishedAt": null, "cancelRequestedAt": null
            }],
            "nextBefore": null
        })
    );
    Ok(())
}

#[tokio::test]
async fn filters_run_list_by_session_profile_effective_model_time_and_newer_cursor() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = admin(&fixture);
    let session = fixture.new_session().await?;
    let session_id = session.id("id");
    let first = submit(&fixture, session_id, "first").await?;
    let override_session = fixture.agent(json!({"model":"other"})).await?;
    let body = prompt("override");
    let reply = fixture
        .submit(override_session.id("id"), "second", "", body)
        .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
    let second = reply.id("runId").parse::<Uuid>()?;
    let foreign = submit_in_new_session(&other).await?;
    query(
        "UPDATE run SET created_at = CASE id
            WHEN $2 THEN '2026-01-02 03:04:05+00'::timestamptz
            ELSE '2026-01-02 03:04:06+00'::timestamptz END
         WHERE application_id = $1 AND id IN ($2, $3)",
    )
    .bind(fixture.app)
    .bind(first)
    .bind(second)
    .execute(&fixture.pool)
    .await?;

    for (filter, expected) in [
        (format!("sessionId={session_id}"), vec![first]),
        (format!("profileId={}", other.profile), vec![foreign]),
        (
            format!("applicationId={}&model=fixture", fixture.app),
            vec![first],
        ),
        (
            format!("model=other&profileId={}", fixture.profile),
            vec![second],
        ),
        (
            format!(
                "profileId={}&createdFrom=2026-01-02T06:04:05%2B03:00&createdTo=2026-01-02T03:04:06Z",
                fixture.profile
            ),
            vec![first],
        ),
        (
            format!("profileId={}&after={first}", fixture.profile),
            vec![second],
        ),
    ] {
        let reply = call(&router, request("GET", &format!("{RUNS}?{filter}")), None).await?;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
        assert_eq!(ids(&reply.json)?, expected, "{filter}");
    }
    Ok(())
}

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

#[tokio::test]
async fn admin_run_event_page_exposes_agent_controls_without_changing_the_public_event()
-> TestResult {
    use patina_store::run_control::{ControlKind, ControlWrite, record};

    let fixture = Fixture::new().await?;
    let id = submit_in_new_session(&fixture).await?;
    let fence = claim(&fixture, id).await?;
    let evidence = json!({"detectorVersion": 1, "firstObservation": 1, "lastObservation": 3});
    assert!(matches!(
        record(&fixture.pool, fence, ControlKind::LoopWarned, 4, &evidence).await?,
        ControlWrite::Recorded
    ));
    let reply = call(
        &admin(&fixture),
        request("GET", &format!("{RUNS}/{id}/events/page")),
        None,
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK);
    let event = &reply.json["events"][1];
    assert_eq!(event["type"], "run.started");
    assert_eq!(
        event["payload"]["agentControls"],
        json!([{
            "reason": "loop_warned",
            "boundary": 4,
            "evidence": evidence,
        }])
    );
    let public = patina_store::events::list_run_events(
        &fixture.pool,
        fence.application_id,
        fence.run_id,
        0,
        10,
    )
    .await?;
    assert_eq!(public.len(), 3);
    assert!(public[1].payload.get("agentControls").is_none());
    assert_eq!(
        public[2].payload,
        json!({"kind":"unchanged_round","action":"warn","step":3})
    );
    Ok(())
}

#[tokio::test]
async fn run_event_page_and_sse_replay_full_payload_in_ledger_order() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = submit_in_new_session(&fixture).await?;
    let fence = claim(&fixture, id).await?;
    let payload =
        json!({"partId": "text-1", "delta": "private output", "additional": {"raw": true}});
    append_run_event(&fixture.pool, fence, "text.delta", &payload).await?;
    finish_run(
        &fixture.pool,
        fence,
        Finished::Succeeded(RunResult::Text {
            text: "private result".into(),
            citations: Vec::new(),
        }),
    )
    .await?;

    let path = format!("{RUNS}/{id}/events");
    let first = call(
        &router,
        request("GET", &format!("{path}/page?limit=2")),
        None,
    )
    .await?;
    assert_eq!(first.status, StatusCode::OK, "{}", first.json);
    assert_eq!(first.json["events"][0]["seq"], 1);
    assert_eq!(first.json["events"][1]["seq"], 2);
    assert_eq!(first.json["nextAfter"], 2);
    let second = call(
        &router,
        request("GET", &format!("{path}/page?after=2")),
        None,
    )
    .await?;
    assert_eq!(second.status, StatusCode::OK, "{}", second.json);
    assert_eq!(second.headers["cache-control"], "no-store");
    assert_eq!(second.json["events"][0]["seq"], 3);
    assert_eq!(second.json["events"][0]["payload"], payload);
    assert_eq!(second.json["events"][1]["type"], "run.succeeded");
    assert_eq!(second.json["events"][1]["seq"], 4);
    assert!(second.json["nextAfter"].is_null());

    let response = router
        .clone()
        .oneshot(
            request("GET", &path)
                .header("Last-Event-ID", "2")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/event-stream; charset=utf-8"
    );
    let body =
        tokio::time::timeout(crate::DB_TIMEOUT, to_bytes(response.into_body(), 64_000)).await??;
    let stream = std::str::from_utf8(&body)?;
    let frames = stream
        .trim_end_matches('\n')
        .split("\n\n")
        .collect::<Vec<_>>();
    assert_eq!(frames.len(), 2);
    for (frame, expected) in frames
        .into_iter()
        .zip(second.json["events"].as_array().ok_or("missing events")?)
    {
        let mut lines = frame.lines();
        assert_eq!(
            lines.next(),
            Some(format!("id: {}", expected["seq"]).as_str())
        );
        let kind = expected["type"].as_str().ok_or("missing event type")?;
        assert_eq!(lines.next(), Some(format!("event: {kind}").as_str()));
        let data = lines
            .next()
            .and_then(|line| line.strip_prefix("data: "))
            .ok_or("missing SSE data")?;
        assert_eq!(serde_json::from_str::<Value>(data)?, *expected);
    }

    let missing = call(
        &router,
        request("GET", &format!("{RUNS}/{}/events/page", Uuid::now_v7())),
        None,
    )
    .await?;
    missing.assert_error(StatusCode::NOT_FOUND, "not_found", "The run was not found.");
    Ok(())
}

async fn cancelled_events(fixture: &Fixture, id: Uuid) -> TestResult<Vec<i32>> {
    Ok(query_scalar(
        "SELECT seq FROM run_event WHERE application_id = $1 AND run_id = $2 AND type = 'run.cancelled'",
    )
    .bind(fixture.app)
    .bind(id)
    .fetch_all(&fixture.pool)
    .await?)
}

#[tokio::test]
async fn concurrent_queued_cancels_return_the_same_terminal_run_and_write_one_event() -> TestResult
{
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let session = fixture.new_session().await?;
    let id = submit(&fixture, session.id("id"), "queued").await?;
    let path = cancel_path(id);
    let (first, repeated) = tokio::try_join!(
        call(&router, request("POST", &path), None),
        call(&router, request("POST", &path), None),
    )?;
    assert_eq!(first.status, StatusCode::ACCEPTED);
    assert_eq!(repeated.status, StatusCode::ACCEPTED);
    assert_eq!(first.json, repeated.json);
    assert_eq!(first.json["status"], "cancelled");
    assert!(first.json["cancelRequestedAt"].is_string());
    assert!(first.json["finishedAt"].is_string());
    assert_eq!(
        first.json["usage"],
        json!({ "inputTokens": null, "outputTokens": null })
    );
    let events = cancelled_events(&fixture, id).await?;
    let last_event_seq: i32 =
        query_scalar("SELECT last_event_seq FROM run WHERE application_id = $1 AND id = $2")
            .bind(fixture.app)
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(events, [last_event_seq]);
    Ok(())
}

async fn claim(fixture: &Fixture, id: Uuid) -> TestResult<RunFence> {
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 30_000).await?;
    let run = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        120_000,
        180_000,
    )
    .await?;
    worker.expire(&fixture.pool).await?;
    let fence = run.ok_or("run was not claimed")?.fence;
    assert_eq!(fence.run_id, RunId(id));
    Ok(fence)
}

#[tokio::test]
async fn running_cancel_records_one_request_and_leaves_completion_to_the_worker() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let session = fixture.new_session().await?;
    let id = submit(&fixture, session.id("id"), "running").await?;
    claim(&fixture, id).await?;
    let path = cancel_path(id);
    let first = call(&router, request("POST", &path), None).await?;
    let repeated = call(&router, request("POST", &path), None).await?;
    for reply in [&first, &repeated] {
        assert_eq!(reply.status, StatusCode::ACCEPTED);
        assert_eq!(reply.json["status"], "running");
        assert!(reply.json["finishedAt"].is_null());
    }
    assert!(first.json["cancelRequestedAt"].is_string());
    assert_eq!(
        first.json["cancelRequestedAt"],
        repeated.json["cancelRequestedAt"]
    );
    assert!(cancelled_events(&fixture, id).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn cancelling_an_already_succeeded_run_returns_it_without_mutating_it() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let session = fixture.new_session().await?;
    let id = submit(&fixture, session.id("id"), "terminal").await?;
    let fence = claim(&fixture, id).await?;
    assert_eq!(
        finish_run(
            &fixture.pool,
            fence,
            Finished::Succeeded(RunResult::Text {
                text: "private result".into(),
                citations: Vec::new(),
            }),
        )
        .await?,
        FinishState::Finished
    );
    let page = list(&router, fixture.app, "").await?;
    let reply = call(&router, request("POST", &cancel_path(id)), None).await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED);
    assert_eq!(reply.json, page["runs"][0]);
    assert_eq!(reply.json["status"], "succeeded");
    assert!(reply.json["cancelRequestedAt"].is_null());
    assert!(cancelled_events(&fixture, id).await?.is_empty());
    Ok(())
}

async fn verify_trace_costs(
    f: &Fixture,
    router: &Router,
    priced: Uuid,
    estimated: Uuid,
    foreign: Uuid,
) -> TestResult {
    // A subscription has usage even though it has no per-request USD price.
    query("INSERT INTO operator_model_call (application_id,tenant_id,run_id,attempt_id,started_at,finished_at,provider,model,
           credential_kind,input_tokens,output_tokens)
           SELECT application_id,tenant_id,run_id,attempt_id,now(),now(),provider,model,'subscription',27,3
           FROM operator_model_call WHERE (application_id,run_id)=($1,$2) LIMIT 1")
        .bind(f.app).bind(priced).execute(&f.pool).await?;
    for id in [priced, estimated, foreign] {
        let path = format!("/admin/v1/applications/{}/executions/{id}", f.app);
        let trace = call(router, request("GET", &path), None).await?;
        if id == foreign {
            assert_eq!(trace.status, StatusCode::NOT_FOUND);
            continue;
        }
        assert_eq!(trace.status, StatusCode::OK);
        assert_eq!(trace.headers["cache-control"], "no-store");
        assert!(!trace.json.to_string().contains("private run input"));
        let calls = trace.json["spans"]
            .as_array()
            .ok_or("missing spans")?
            .iter()
            .filter(|s| s["name"] == "chat")
            .map(|s| &s["attributes"])
            .collect::<Vec<_>>();
        if id == estimated {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0]["patina.cost.status"], "estimated");
            assert_eq!(calls[0]["patina.cost.usd"], "12");
            assert_eq!(calls[0]["patina.cost.source"], "recovery_input_estimate");
            assert_eq!(calls[0]["patina.usage.complete"], false);
        } else {
            assert_eq!(calls.len(), 3);
            let sub = calls
                .iter()
                .find(|c| c["patina.credential.kind"] == "subscription")
                .ok_or("missing subscription")?;
            assert_eq!(sub["gen_ai.usage.input_tokens"], 27);
            assert_eq!(sub["gen_ai.usage.output_tokens"], 3);
            assert_eq!(sub["patina.cost.status"], "not_applicable");
            assert!(sub["patina.cost.usd"].is_null());
            assert_eq!(
                calls
                    .iter()
                    .filter(|c| c["patina.cost.status"] == "exact")
                    .count(),
                2
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn admin_limit_resume_retries_provider_waits_without_a_grant() -> TestResult {
    use patina_contracts::v1::LimitReason;
    use patina_store::{limit_waits, mcp_tasks::Parked};
    for reason in [
        LimitReason::ProviderCredit,
        LimitReason::SubscriptionWindow,
        LimitReason::RateLimit,
    ] {
        let f = Fixture::new().await?;
        let id = submit_in_new_session(&f).await?;
        let run = claim(&f, id).await?;
        let until = chrono::Utc::now() + chrono::Duration::hours(2);
        assert_eq!(
            limit_waits::park(&f.pool, run, reason, Some(until)).await?,
            Parked::Parked
        );
        let router = admin(&f);
        let path = format!("{RUNS}/{id}/resume");
        for status in [StatusCode::ACCEPTED, StatusCode::OK] {
            let reply = call(
                &router,
                request("POST", &path).header("idempotency-key", "retry"),
                Some(json!({})),
            )
            .await?;
            assert_eq!(reply.status, status, "{}", reply.json);
            assert_eq!(reply.json, json!({"runId":id}));
        }
        assert!(sqlx::query_scalar::<_,bool>("SELECT retry_provider FROM run WHERE application_id=$1 AND id=$2 AND status='queued'")
        .bind(f.app).bind(id).fetch_one(&f.pool).await?);
    }
    Ok(())
}

async fn problems(router: &Router, filters: &str) -> TestResult<Value> {
    let path = format!("/admin/v1/problems?{filters}");
    let reply = call(router, request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["cache-control"], "no-store");
    Ok(reply.json)
}

#[tokio::test]
async fn merged_problems_separate_applications_and_page_after_filtering_calls() -> TestResult {
    use patina_contracts::v1::ProblemCategory::{Environment, Other};
    use patina_store::workflows::{ReportProblemOutcome, report_problem};
    let f = Fixture::new().await?;
    let mut other = Fixture::new().await?;
    let original = claim(&other, submit_in_new_session(&other).await?).await?;
    query("INSERT INTO application_profile(application_id,profile_id) VALUES ($1,$2)")
        .bind(other.app)
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
    other.profile.clone_from(&f.profile);
    let router = admin(&f);
    let scope = format!("applicationId={}", f.app);
    let first = claim(&f, submit_in_new_session(&f).await?).await?;
    let second = claim(&f, submit_in_new_session(&f).await?).await?;
    let foreign = claim(&other, submit_in_new_session(&other).await?).await?;
    let sample = "<b>Straße closed</b>";
    for (run, path, category, message) in [
        (first, "a", Environment, "  <b>STRASSE\n  closed</b> "),
        (first, "a", Environment, "  <b>STRASSE\n  closed</b> "),
        (first, "b", Environment, "  <b>STRASSE\n  closed</b> "),
        (first, "c", Other, sample),
        (second, "a", Environment, sample),
        (original, "a", Environment, sample),
        (foreign, "a", Environment, sample),
    ] {
        assert!(matches!(
            report_problem(&f.pool, run, path, category, message.into()).await?,
            ReportProblemOutcome::Recorded
        ));
    }
    let all = problems(&router, "category=environment").await?;
    let matching: Vec<_> = all["problems"]
        .as_array()
        .ok_or("missing list")?
        .iter()
        .filter(|row| row["profileId"] == f.profile)
        .collect();
    assert_eq!(matching.len(), 2);
    assert_eq!(matching[0]["applicationId"], json!(other.app));
    assert_eq!(matching[0]["count"], 1);
    let profiles = problems(&router, &format!("applicationId={}", other.app)).await?;
    assert_eq!(
        profiles["problems"][1]["recentRunIds"],
        json!([original.run_id])
    );
    assert_ne!(profiles["problems"][1]["profileId"], f.profile);
    let page = problems(&router, &format!("{scope}&limit=1")).await?;
    let row = &page["problems"][0];
    assert_eq!(row["applicationId"], json!(f.app));
    assert_eq!(row["message"], sample);
    assert_eq!(row["count"], 3);
    assert_eq!(row["recentRunIds"], json!([second.run_id, first.run_id]));
    let before = page["nextBefore"].as_str().ok_or("missing cursor")?;
    let next = problems(&router, &format!("{scope}&before={before}&limit=1")).await?;
    assert_eq!(next["problems"][0]["category"], "other");
    assert!(next["nextBefore"].is_null());
    let last = row["lastSeen"].as_str().ok_or("missing lastSeen")?;
    let filter = format!("{scope}&category=environment");
    let older = problems(&router, &format!("{filter}&createdTo={last}")).await?;
    assert_eq!(older["problems"][0]["count"], 2);
    assert_eq!(older["problems"][0]["firstSeen"], row["firstSeen"]);
    let recent = problems(&router, &format!("{filter}&createdFrom={last}")).await?;
    assert_eq!(recent["problems"][0]["count"], 1);
    assert_eq!(recent["problems"][0]["firstSeen"], last);
    assert_eq!(
        recent["problems"][0]["recentRunIds"],
        json!([second.run_id])
    );
    Ok(())
}

#[tokio::test]
async fn problem_list_rejects_invalid_filters_and_application_keys() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = "/admin/v1/problems";
    let reply = call(&router, f.request("GET", path), None).await?;
    assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
    for filter in [
        "category=unknown",
        "category=other&category=other",
        "applicationId=no",
        "limit=101",
        "before=not-a-cursor",
        "createdFrom=tomorrow",
        "createdFrom=2026-01-01T00:00:00Z&createdTo=2026-01-01T00:00:00Z",
    ] {
        let reply = call(&router, request("GET", &format!("{path}?{filter}")), None).await?;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{filter}");
    }
    Ok(())
}

#[tokio::test]
async fn purging_run_events_also_purges_problem_text() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let scope = format!("applicationId={}", f.app);
    let id = submit_in_new_session(&f).await?;
    let fence = claim(&f, id).await?;
    patina_store::workflows::report_problem(
        &f.pool,
        fence,
        "report",
        patina_contracts::v1::ProblemCategory::Other,
        "sample".into(),
    )
    .await?;
    assert_eq!(problems(&router, &scope).await?["problems"][0]["count"], 1);
    finish_run(
        &f.pool,
        fence,
        Finished::Succeeded(RunResult::Text {
            text: "done".into(),
            citations: Vec::new(),
        }),
    )
    .await?;
    query(
        "UPDATE run SET finished_at=now()-interval '100 years' WHERE (application_id,id)=($1,$2)",
    )
    .bind(f.app)
    .bind(id)
    .execute(&f.pool)
    .await?;
    assert_eq!(
        patina_store::retention::purge_expired_run_events(&f.pool, Some(ApplicationId(f.app)), 1)
            .await?,
        1
    );
    assert_eq!(problems(&router, &scope).await?["problems"], json!([]));
    let retained: i64 = query_scalar(
        "SELECT count(message) FROM run_problem_call WHERE (application_id,run_id)=($1,$2)",
    )
    .bind(f.app)
    .bind(id)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(retained, 0);
    Ok(())
}
