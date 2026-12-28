use crate::{ACTOR, admin::ADMIN_UNAUTHENTICATED};

use super::*;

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
