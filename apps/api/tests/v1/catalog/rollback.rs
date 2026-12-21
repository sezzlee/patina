use super::*;

fn constant(value: u64) -> Value {
    workflow(&json!({"kind":"value","id":"answer","value":{"kind":"literal","value":value}}))
}

async fn two_versions(f: &Fixture, name: &str, body: Value) -> TestResult<(Value, Value)> {
    let first = post(
        f,
        "/v1/catalog",
        name,
        json!({"name":name,"displayName":name,"body":body}),
    )
    .await?;
    assert_eq!(first.status, StatusCode::OK, "{}", first.json);
    let second = post(
        f,
        &format!("/v1/catalog/{}/versions", first.id("entryId")),
        &format!("{name}-second"),
        json!({"body":constant(2),"expectedLatestVersion":1}),
    )
    .await?;
    assert_eq!(second.status, StatusCode::OK, "{}", second.json);
    Ok((first.json, second.json))
}

fn restore(first: &Value) -> Value {
    json!({"sourceVersion":1,"expectedLatestVersion":2,"expectedSourceDigest":first["digest"]})
}

#[tokio::test]
async fn rollback_republishes_exact_integers_and_replays_the_receipt_after_an_append() -> TestResult
{
    let f = publishing_app().await?;
    let original = constant(9_007_199_254_740_993);
    let (first, second) = two_versions(&f, "quote", original.clone()).await?;
    let id = first["entryId"].as_str().unwrap();
    let path = format!("/v1/catalog/{id}/rollback");
    let versions = format!("/v1/catalog/{id}/versions");
    let request = restore(&first);
    let result = post(&f, &path, "restore", request.clone()).await?;
    assert_eq!(result.status, StatusCode::OK, "{}", result.json);
    let version = &result.json["version"];
    assert_eq!(version["entryId"], id);
    assert_eq!(version["version"], 3);
    assert_eq!(version["body"], original);
    assert_eq!(version["digest"], first["digest"]);
    assert_eq!(version["publishedBy"], "application");
    let receipt = &result.json["receipt"];
    Uuid::parse_str(receipt["id"].as_str().unwrap())?;
    assert_eq!(receipt["previousVersion"], 2);
    assert_eq!(receipt["rollbackSourceVersion"], 1);
    assert_eq!(receipt["approvedDefinitionDigest"], first["digest"]);
    let fourth = post(
        &f,
        &versions,
        "fourth",
        json!({"body":constant(4),"expectedLatestVersion":3}),
    )
    .await?;
    assert_eq!(fourth.json["version"], 4);
    let replay = post(&f, &path, "restore", request.clone()).await?;
    assert_eq!(replay.status, StatusCode::OK);
    assert_eq!(replay.json, result.json);
    let history = call(&f.router, f.request("GET", &versions), None).await?;
    assert_eq!(
        history.json["versions"],
        json!([fourth.json, version, second, first])
    );
    let mut changed = request.clone();
    changed["expectedLatestVersion"] = json!(4);
    for (key, body) in [
        ("restore", changed),
        ("quote", request.clone()),
        ("fourth", request),
    ] {
        let conflict = post(&f, &path, key, body).await?;
        assert_eq!(conflict.status, StatusCode::CONFLICT);
        assert_eq!(conflict.json["code"], "idempotency_conflict");
    }
    query("UPDATE application SET catalog_management=false WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    let denied = post(&f, &path, "restore", restore(&first)).await?;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    assert_eq!(denied.json["code"], "forbidden");
    Ok(())
}

#[tokio::test]
async fn rollback_and_append_cannot_both_advance_the_same_head() -> TestResult {
    let f = publishing_app().await?;
    let (first, second) = two_versions(&f, "quote", constant(1)).await?;
    let id = first["entryId"].as_str().unwrap();
    let path = format!("/v1/catalog/{id}/rollback");
    let versions = format!("/v1/catalog/{id}/versions");
    let (rollback, append) = tokio::try_join!(
        post(&f, &path, "restore", restore(&first)),
        post(
            &f,
            &versions,
            "next",
            json!({"body":constant(3),"expectedLatestVersion":2})
        )
    )?;
    let (winner, loser, receipts) = if rollback.status == StatusCode::OK {
        (&rollback.json["version"], &append, 1)
    } else {
        assert_eq!(append.status, StatusCode::OK, "{}", append.json);
        (&append.json, &rollback, 0)
    };
    assert_eq!(winner["version"], 3);
    assert_eq!(loser.status, StatusCode::CONFLICT, "{}", loser.json);
    assert_eq!(loser.json["code"], "catalog_version_conflict");
    let history = call(&f.router, f.request("GET", &versions), None).await?;
    assert_eq!(history.json["versions"], json!([winner, second, first]));
    let count: i64 = query_scalar(
        "SELECT count(*) FROM catalog_publication_receipt WHERE application_id=$1 AND entry_id=$2",
    )
    .bind(f.app)
    .bind(Uuid::parse_str(id)?)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(count, receipts);
    Ok(())
}

#[tokio::test]
async fn rollback_requires_an_earlier_version_of_the_same_active_workflow() -> TestResult {
    let f = publishing_app().await?;
    let other = publishing_app().await?;
    let (first, second) = two_versions(&f, "quote", constant(1)).await?;
    let (different, _) = two_versions(&f, "other", constant(77)).await?;
    let entry = format!("/v1/catalog/{}", first["entryId"].as_str().unwrap());
    let path = format!("{entry}/rollback");
    let request = restore(&first);
    let foreign = post(&other, &path, "restore", request.clone()).await?;
    assert_eq!(foreign.status, StatusCode::NOT_FOUND);
    assert_eq!(foreign.json["code"], "not_found");
    for body in [
        restore(&different),
        json!({"sourceVersion":2,"expectedLatestVersion":2,"expectedSourceDigest":second["digest"]}),
    ] {
        let conflict = post(&f, &path, "restore", body).await?;
        assert_eq!(conflict.status, StatusCode::CONFLICT);
        assert_eq!(conflict.json["code"], "catalog_version_conflict");
    }
    let missing_key = call(&f.router, f.request("POST", &path), Some(request.clone())).await?;
    assert_eq!(missing_key.status, StatusCode::BAD_REQUEST);
    assert_eq!(missing_key.json["code"], "invalid_request");
    let mut cross_entry = request.clone();
    cross_entry["sourceEntryId"] = different["entryId"].clone();
    for invalid in [
        cross_entry,
        json!({"sourceVersion":1,"expectedSourceDigest":first["digest"]}),
        json!({"sourceVersion":1,"expectedLatestVersion":2,"expectedSourceDigest":"bad"}),
    ] {
        let refused = post(&f, &path, "restore", invalid).await?;
        assert_eq!(refused.status, StatusCode::BAD_REQUEST);
        assert_eq!(refused.json["code"], "invalid_request");
    }
    let current = call(&f.router, f.request("GET", &entry), None).await?;
    assert_eq!(current.json["latestVersion"], 2);
    let archived = call(&f.router, f.request("DELETE", &entry), None).await?;
    assert_eq!(archived.status, StatusCode::NO_CONTENT);
    let refused = post(&f, &path, "restore", request).await?;
    assert_eq!(refused.status, StatusCode::CONFLICT);
    assert_eq!(refused.json["code"], "catalog_archived");
    Ok(())
}

#[tokio::test]
async fn rollback_rechecks_archived_agent_dependencies_and_refuses_agent_entries() -> TestResult {
    let f = publishing_app().await?;
    let agent = post(
        &f,
        "/v1/catalog",
        "agent",
        json!({"name":"editor","displayName":"Editor","body":definition(&f,"original")}),
    )
    .await?;
    let id = agent.id("entryId");
    let agent_path = format!("/v1/catalog/{id}");
    let body = workflow(&json!({"kind":"agent","id":"review","prompt":["go"],
        "agent":{"type":"catalog","id":id,"version":1}}));
    let (first, _) = two_versions(&f, "review", body).await?;
    let wrong_kind = post(
        &f,
        &format!("{agent_path}/rollback"),
        "agent-restore",
        restore(&agent.json),
    )
    .await?;
    assert_eq!(wrong_kind.status, StatusCode::NOT_FOUND);
    let archived = call(&f.router, f.request("DELETE", &agent_path), None).await?;
    assert_eq!(archived.status, StatusCode::NO_CONTENT);
    let entry = format!("/v1/catalog/{}", first["entryId"].as_str().unwrap());
    let refused = post(&f, &format!("{entry}/rollback"), "restore", restore(&first)).await?;
    assert_eq!(refused.status, StatusCode::NOT_FOUND);
    assert_eq!(refused.json["code"], "not_found");
    assert_eq!(
        call(&f.router, f.request("GET", &entry), None).await?.json["latestVersion"],
        2
    );
    Ok(())
}
