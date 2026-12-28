use super::*;

#[tokio::test]
async fn cross_application_and_actor_resources_are_hidden() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let session = session.id("id");
    let reply = fixture
        .submit(session, "first", "", prompt("hello"))
        .await?;
    let run = reply.id("runId");
    let (_, other_key) = application(&fixture.pool).await?;

    for (key, actor) in [(&other_key, ACTOR), (&fixture.key, "another-actor")] {
        let scoped = |method: &str, path: &str| {
            Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", format!("Bearer {key}"))
                .header("patina-tenant", TENANT)
                .header("patina-actor", actor)
        };
        let reply = call(
            &fixture.router,
            scoped("POST", &format!("/v1/sessions/{session}/runs"))
                .header("idempotency-key", "first"),
            Some(prompt("hello")),
        )
        .await?;
        reply.assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The session was not found.",
        );
        let reply = call(
            &fixture.router,
            scoped("GET", &format!("/v1/runs/{run}")),
            None,
        )
        .await?;
        reply.assert_error(StatusCode::NOT_FOUND, "not_found", "The run was not found.");
        let reply = call(
            &fixture.router,
            scoped("POST", &format!("/v1/sessions/{session}/runs/reconcile"))
                .header("idempotency-key", "first"),
            Some(json!({ "digest": { "version": "limit-aware-v1", "value": "0".repeat(64) } })),
        )
        .await?;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.json, json!({ "type": "unresolved" }));
    }
    Ok(())
}

#[tokio::test]
async fn execution_tree_is_actor_scoped_and_variant_is_attribution_only() -> TestResult {
    let f = Fixture::new().await?;
    let session = f.new_session().await?;
    let mut body = prompt("private-submission-canary");
    body["experimentVariantId"] = json!("a-42");
    let first = f.submit(session.id("id"), "a", "", body.clone()).await?;
    assert_eq!(first.status, StatusCode::ACCEPTED, "{}", first.json);
    assert_eq!(first.json["executionPolicyVersion"], "root-ledger-v2");
    assert_eq!(first.json["experimentVariantId"], "a-42");
    let id = first.id("runId");
    body["experimentVariantId"] = json!("b");
    assert_eq!(
        f.submit(session.id("id"), "a", "", body.clone())
            .await?
            .status,
        StatusCode::CONFLICT
    );
    let unrelated = f.new_session().await?;
    assert_eq!(
        f.submit(unrelated.id("id"), "b", "", body).await?.status,
        StatusCode::ACCEPTED
    );
    let filtered = call(
        &f.router,
        f.request("GET", "/v1/executions?experimentVariantId=a-42"),
        None,
    )
    .await?;
    assert_eq!(filtered.json["rootIds"], json!([id]));
    let path = format!("/v1/executions/{id}");
    let result = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(result.status, StatusCode::OK, "{}", result.json);
    assert_eq!(result.headers["cache-control"], "no-store");
    assert_eq!(result.json["rootId"], id);
    assert_eq!(result.json["totals"], json!([]));
    assert_eq!(result.json["spans"].as_array().unwrap().len(), 1);
    assert_eq!(result.json["spans"][0]["id"], id);
    assert!(
        !result
            .json
            .to_string()
            .contains("private-submission-canary")
    );
    let (_, other) = application(&f.pool).await?;
    for (key, tenant, actor) in [
        (&f.key, TENANT, "different"),
        (&f.key, "another", ACTOR),
        (&other, TENANT, ACTOR),
    ] {
        let request = Request::get(&path)
            .header("authorization", format!("Bearer {key}"))
            .header("patina-tenant", tenant)
            .header("patina-actor", actor);
        assert_eq!(
            call(&f.router, request, None).await?.status,
            StatusCode::NOT_FOUND
        );
    }
    Ok(())
}
