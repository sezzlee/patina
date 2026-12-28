use super::*;

#[tokio::test]
async fn team_lead_can_rotate_its_gateway_grant_but_an_assigned_member_cannot() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    query("UPDATE profile_revision SET settings=settings||'{\"callModels\":[\"fixture\"]}', deadline_ms=60000 WHERE profile_id=$1")
        .bind(&f.profile).execute(&f.pool).await?;
    let member = |name: &str| {
        json!({"name":name,"agent":{"type":"inline","definition":{"formatVersion":1,
        "profile":{"id":f.profile,"revision":1}}},"send":true,"wake":true,"assign":name=="lead"})
    };
    let team = call(
        &f.router,
        f.request("POST", "/v1/teams"),
        Some(json!({
            "members":[member("lead"),member("editor")],
            "limits":{"maxMessages":4,"maxParallel":2,"maxTasks":3,"maxTurns":8,"durationMs":60000}
        })),
    )
    .await?;
    let session = team.json["members"][0]["sessionId"]
        .as_str()
        .ok_or("lead session")?;
    let root = f
        .submit(session, "start", "", user_submission(&gateway, OFFER)?)
        .await?;
    assert_eq!(root.status, StatusCode::ACCEPTED, "{}", root.json);
    let lead = super::accounting::claim(&f).await?;
    let path = format!("/v1/runs/{}/gateway-grant", lead.fence.run_id.0);
    let current = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(current.status, StatusCode::OK);
    let mut expected = current.json;
    expected.as_object_mut().ok_or("grant")?.remove("runId");
    let rotation = json!({"expected":expected,"productFence":2,"token":"replacement-team-token"});
    let rotated = call(&f.router, f.request("POST", &path), Some(rotation.clone())).await?;
    assert_eq!(rotated.status, StatusCode::OK, "{}", rotated.json);
    assert_eq!(rotated.json["grantGeneration"], 2);
    let sent = patina_store::teams::command(
        &f.pool,
        lead.fence,
        "assign",
        &json!({"action":"assign","member":"editor","text":"review"}),
    )
    .await?;
    assert!(matches!(sent, patina_store::teams::Reply::Data(_)));
    let child = super::accounting::claim(&f).await?;
    let path = format!("/v1/runs/{}/gateway-grant", child.fence.run_id.0);
    assert_eq!(
        call(&f.router, f.request("POST", &path), Some(rotation))
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test]
async fn standalone_workflow_grant_rotation_is_scoped_and_preserves_the_pin() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let body = workflow_request(
        &gateway,
        &json!({"kind":"agent","id":"review","gateway":true,"prompt":["Read"],
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}}}),
    )?;
    let accepted = submit_workflow(&f, body.clone()).await?;
    let id = accepted.id("id");
    let unrelated = call(
        &f.router,
        f.request("POST", "/v1/workflows")
            .header("idempotency-key", "independent"),
        Some(body.clone()),
    )
    .await?;
    let unrelated_path = format!("/v1/workflows/{}/gateway-grant", unrelated.id("id"));
    let path = format!("/v1/workflows/{id}/gateway-grant");
    let version = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(version.headers["cache-control"], "no-store");
    let registration: i64 =
        query_scalar("SELECT gateway_registration_generation FROM application WHERE id=$1")
            .bind(f.app)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(
        version.json,
        json!({"registration":registration,"productFence":1,"grantGeneration":1})
    );
    let rotation =
        json!({"expected":version.json,"productFence":2,"token":"renewed-workflow-token"});
    check_workflow_grant_scope(&f, &path, &rotation).await?;
    let mut stale = rotation.clone();
    stale["expected"]["registration"] = json!(registration + 1);
    let mut reused = rotation.clone();
    reused["token"] = json!(TOKEN);
    for invalid in [stale, reused] {
        assert_eq!(
            call(&f.router, f.request("POST", &path), Some(invalid))
                .await?
                .status,
            StatusCode::CONFLICT
        );
    }
    let rotate = || call(&f.router, f.request("POST", &path), Some(rotation.clone()));
    let (a, b) = tokio::try_join!(rotate(), rotate())?;
    let (success, conflict) = if a.status == StatusCode::OK {
        (a, b)
    } else {
        (b, a)
    };
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(success.headers["cache-control"], "no-store");
    assert_eq!(
        success.json,
        json!({"registration":registration,"productFence":2,"grantGeneration":2})
    );
    assert_eq!(
        call(&f.router, f.request("GET", &unrelated_path), None)
            .await?
            .json,
        version.json
    );
    let lower = json!({"expected":success.json,"productFence":1,"token":"yet-another-token"});
    assert_eq!(
        call(&f.router, f.request("POST", &path), Some(lower))
            .await?
            .status,
        StatusCode::CONFLICT
    );
    let pin:(Uuid,String)=query_as("SELECT gateway_scope_id,digest FROM workflow_gateway_catalog_pin WHERE (application_id,workflow_id)=($1,$2)")
        .bind(f.app).bind(Uuid::parse_str(id)?).fetch_one(&f.pool).await?;
    assert_eq!(json!(pin.0), body["gatewayScopeId"]);
    assert_eq!(pin.1, body["toolGateway"]["catalogDigest"]);
    rotate_catalog(&f).await?;
    assert_eq!(
        call(&f.router, f.request("GET", &path), None).await?.status,
        StatusCode::NOT_FOUND
    );
    let stale = json!({"expected":success.json,"productFence":3,"token":"third-workflow-token"});
    assert_ne!(
        call(&f.router, f.request("POST", &path), Some(stale))
            .await?
            .status,
        StatusCode::OK
    );
    Ok(())
}

async fn check_workflow_grant_scope(f: &Fixture, path: &str, rotation: &Value) -> TestResult {
    for (tenant, actor) in [(super::TENANT, "other"), ("other", super::ACTOR)] {
        for method in ["GET", "POST"] {
            let request = axum::http::Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", format!("Bearer {}", f.key))
                .header("patina-tenant", tenant)
                .header("patina-actor", actor);
            assert_eq!(
                call(
                    &f.router,
                    request,
                    (method == "POST").then(|| rotation.clone())
                )
                .await?
                .status,
                StatusCode::NOT_FOUND
            );
        }
    }
    let other = Fixture::new().await?;
    assert_eq!(
        call(&other.router, other.request("GET", path), None)
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    Ok(())
}
