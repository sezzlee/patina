use super::*;

#[tokio::test]
async fn requires_ready_fleet_and_exposes_only_scoped_resources() -> TestResult {
    use patina_store::execution::WorkerRegistration;
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60000).await?;
    let mut tx = f.pool.begin().await?;
    sqlx::query("UPDATE worker_registration SET adapters=adapters #- '{patina,maintenanceLedgerFormats}',draining=true WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&mut *tx).await?;
    tx.commit().await?;
    let settings = json!({

        "rootDefaults":{
            "limits":{"maxDepth":0,"maxParallel":1,"executionMs":60000,"wallMs":120_000,
                      "maxModelAttempts":4,"maxModelTurns":3},

        }
    });
    let mut strict = settings.clone();
    strict["rootDefaults"]["limits"]
        .as_object_mut()
        .ok_or("missing root limits")?
        .remove("maxDepth");
    let report = call(
        &router,
        request("GET", "/admin/v1/execution-readiness"),
        None,
    )
    .await?;
    assert_eq!(report.status, StatusCode::OK, "{}", report.json);
    assert_eq!(report.json["fleetReady"], false);
    assert!(
        report.json["applications"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["applicationId"] == f.app.to_string()
                && !a["blockers"].as_array().unwrap().is_empty())
    );
    let session = f.new_session().await?;
    let rejected = f
        .submit(
            session.id("id"),
            "blocked",
            "",
            json!({"input":{"kind":"text","text":"hello"}}),
        )
        .await?;
    assert_eq!(rejected.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(rejected.json["code"], "unavailable");
    worker.heartbeat(&f.pool, 60000).await?;
    let changed = call(&router, request("PATCH", &path), Some(settings)).await?;
    assert_eq!(changed.status, StatusCode::OK, "{}", changed.json);
    check_strict_activation(&f, &router, &path, strict).await?;
    Ok(())
}

async fn check_strict_activation(
    f: &Fixture,
    router: &axum::Router,
    path: &str,
    mut settings: serde_json::Value,
) -> TestResult {
    let enabled = call(router, request("PATCH", path), Some(settings.clone())).await?;
    assert_eq!(enabled.status, StatusCode::OK, "{}", enabled.json);
    settings["rootDefaults"]["limits"]["maxDepth"] = json!(4);
    assert!(
        call(router, request("PATCH", path), Some(settings))
            .await?
            .status
            .is_client_error()
    );
    sqlx::query("UPDATE profile_revision SET credential_ref=NULL WHERE profile_id=$1")
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
    assert_ledger_coordination(f).await?;
    for (agent, model, source) in [
        (json!({}), "fixture", "profile"),
        (json!({"model":"other"}), "other", "definition"),
    ] {
        let session = f.agent(agent).await?;
        let accepted = f
            .submit(
                session.id("id"),
                source,
                "",
                json!({"input":{"kind":"text","text":"hello"}}),
            )
            .await?;
        assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
        assert_eq!(accepted.json["effectiveResourceLimits"]["maxDepth"], 3);
        let detail = call(
            router,
            request("GET", &format!("/admin/v1/runs/{}", accepted.id("runId"))),
            None,
        )
        .await?;
        assert_eq!(
            detail.json["authority"],
            json!({"formatVersion":2,"ancestors":[],"model":model,"modelSource":source,"amendOwnPlan":false})
        );
        assert_ledger_expiry(f, accepted.id("runId")).await?;
    }
    Ok(())
}

async fn assert_ledger_expiry(f: &Fixture, id: &str) -> TestResult {
    let run = Uuid::parse_str(id)?;
    sqlx::query("UPDATE execution_root SET execution_used_us=execution_limit_us WHERE (application_id,id)=($1,$2)").bind(f.app).bind(run).execute(&f.pool).await?;
    patina_store::execution::recover_expired_runs(&f.pool, Some(ApplicationId(f.app))).await?;
    let status = call(
        &f.router,
        f.request("GET", &format!("/v1/runs/{run}")),
        None,
    )
    .await?;
    assert_eq!(status.json["failure"]["code"], "resource_exhausted");
    assert_eq!(status.json["exhaustion"]["dimension"], "execution");
    assert_eq!(status.json["resources"]["spend"]["root"]["usd"], 0.0);
    Ok(())
}

async fn assert_ledger_coordination(f: &Fixture) -> TestResult {
    let member = |name: &str| {
        json!({
            "name":name,
            "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
            "send":true,"wake":true,"assign":false
        })
    };
    let team = call(
        &f.router,
        f.request("POST", "/v1/teams"),
        Some(json!({
            "members":[member("lead"),member("editor")],
            "limits":{"maxMessages":4,"maxParallel":2,"maxTasks":3,"maxTurns":8,"durationMs":750}
        })),
    )
    .await?;
    assert_eq!(team.status, StatusCode::OK, "{}", team.json);
    let session = team.json["members"][0]["sessionId"]
        .as_str()
        .ok_or("missing member")?;
    let accepted = f
        .submit(
            session,
            "team",
            "",
            json!({"input":{"kind":"text","text":"hello"}}),
        )
        .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    let root = accepted.id("runId");
    assert_eq!(accepted.json["executionRootId"], root);
    let uri = format!("/v1/executions/{root}/resources");
    let snapshot = call(&f.router, f.request("GET", &uri), None).await?;
    assert_eq!(snapshot.json["counters"]["tasks"]["ceiling"], 3);
    assert_eq!(snapshot.json["counters"]["messages"]["ceiling"], 4);
    assert_eq!(snapshot.json["effectiveResourceLimits"]["executionMs"], 750);
    assert_eq!(snapshot.json["resources"]["spend"]["root"]["usd"], 0.0);
    assert_ledger_scope(f, root, &uri).await?;

    sqlx::query(
        "UPDATE profile_revision SET settings=jsonb_set(settings,'{delegate}','true')
                 WHERE profile_id=$1 AND revision=1",
    )
    .bind(&f.profile)
    .execute(&f.pool)
    .await?;
    let session = f.new_session().await?;
    let response = f
        .submit(
            session.id("id"),
            "delegate",
            "",
            json!({"input":{"kind":"text","text":"hello"}}),
        )
        .await?;
    assert_eq!(response.status, StatusCode::ACCEPTED, "{}", response.json);
    let version: i16 =
        query_scalar("SELECT ledger_format FROM execution_root WHERE application_id=$1 AND id=$2")
            .bind(f.app)
            .bind(Uuid::parse_str(response.id("runId"))?)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(version, 2);
    sqlx::query("UPDATE profile_revision SET settings=settings-'delegate' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
    Ok(())
}

async fn assert_ledger_scope(f: &Fixture, run: &str, uri: &str) -> TestResult {
    let other = format!("/v1/executions/{run}/resources?nodeId={}", Uuid::now_v7());
    assert_eq!(
        call(&f.router, f.request("GET", &other), None)
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    let (_, other_key) = super::super::application(&f.pool).await?;
    for (key, tenant, actor) in [
        (&f.key, super::super::TENANT, "other"),
        (&f.key, "other", super::super::ACTOR),
        (&other_key, super::super::TENANT, super::super::ACTOR),
    ] {
        let lookup = Request::get(uri)
            .header("authorization", format!("Bearer {key}"))
            .header("patina-tenant", tenant)
            .header("patina-actor", actor);
        assert_eq!(
            call(&f.router, lookup, None).await?.status,
            StatusCode::NOT_FOUND
        );
    }
    Ok(())
}

#[tokio::test]
async fn root_settings_pin_each_counter_and_report_configuration_errors() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    let original = call(&router, request("GET", &path), None).await?;
    let mut defaults = original.json["rootDefaults"].clone();
    let submit = async || -> TestResult<Uuid> {
        let session = f.new_session().await?;
        let r = f
            .submit(
                session.id("id"),
                "pin",
                "",
                json!({"input":{"kind":"text","text":"hi"}}),
            )
            .await?;
        assert_eq!(r.status, StatusCode::ACCEPTED, "{}", r.json);
        Ok(r.id("runId").parse()?)
    };
    let first = submit().await?;
    defaults["limits"]["maxUsd"] = json!(0.125);
    let fields = [
        "maxChildren",
        "maxDescendants",
        "maxWorkflowCalls",
        "maxInvocations",
        "maxInvocationAttempts",
        "maxTasks",
        "maxMessages",
    ];
    for (i, k) in fields.iter().enumerate() {
        defaults[k] = json!(-1);
        assert_eq!(
            call(
                &router,
                request("PATCH", &path),
                Some(json!({"rootDefaults":defaults}))
            )
            .await?
            .status,
            StatusCode::BAD_REQUEST
        );
        defaults[k] = json!(i);
    }
    let changed = call(
        &router,
        request("PATCH", &path),
        Some(json!({"rootDefaults":defaults})),
    )
    .await?;
    assert_eq!(changed.json["rootDefaults"], defaults);
    let second = submit().await?;
    let pinned:Vec<Option<String>>=query_scalar("SELECT max_usd::text FROM execution_root WHERE application_id=$1 AND id IN ($2,$3) ORDER BY id=$3").bind(f.app).bind(first).bind(second).fetch_all(&f.pool).await?;
    assert_eq!(pinned, vec![None, Some("0.125".into())]);
    for (id, expected) in [
        (first, vec![1000, 1000, 1000, 1000, 256, 64, 16]),
        (second, vec![0, 1, 4, 3, 6, 5, 2]),
    ] {
        let limits:Vec<i64>=query_scalar("SELECT ceiling FROM execution_counter WHERE application_id=$1 AND root_id=$2 AND node_id=$2 ORDER BY dimension").bind(f.app).bind(id).fetch_all(&f.pool).await?;
        assert_eq!(limits, expected);
    }
    sqlx::query("UPDATE application SET root_max_model_turns=NULL WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
        .bind(&f.profile)
        .bind(json!({"delegate":true,"callModels":["other"]}))
        .execute(&f.pool)
        .await?;
    let report = call(
        &router,
        request("GET", "/admin/v1/execution-readiness"),
        None,
    )
    .await?;
    let problems = report.json["applications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["applicationId"] == f.app.to_string())
        .unwrap()["blockers"]
        .to_string();
    for required in ["rootDefaults", "settings.callModels"] {
        assert!(problems.contains(required), "{problems}");
    }
    let session = f.new_session().await?;
    let denied = f
        .submit(
            session.id("id"),
            "refuse",
            "",
            json!({"input":{"kind":"text","text":"hi"}}),
        )
        .await?;
    assert_eq!(denied.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(denied.json["code"], "unavailable");
    Ok(())
}
