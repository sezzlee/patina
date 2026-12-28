use super::*;

async fn submit_run(f: &Fixture, key: &str) -> TestResult<Reply> {
    let session = f.new_session().await?;
    f.submit(
        session.id("id"),
        key,
        "",
        json!({"input":{"kind":"text","text":"read the record"},"toolGateway":grant()}),
    )
    .await
}

#[tokio::test]
async fn first_run_after_registration_may_use_the_discovered_tools() -> TestResult {
    let f = Fixture::new().await?;
    let _gateway = registered_gateway(&f).await?;
    let accepted = submit_run(&f, "first").await?;
    let definition:Value=query_scalar("SELECT definition FROM mcp_tool_policy WHERE application_id=$1 AND original_name='Read-Record'")
        .bind(f.app).fetch_one(&f.pool).await?;
    assert_eq!(
        definition,
        json!({"description":"Read a record","inputSchema":{"type":"object","additionalProperties":false},
        "outputSchema":null,"readOnly":true})
    );
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(
        authorized_tools(&f, Uuid::parse_str(accepted.id("runId"))?).await?,
        [("Read-Record".into(), "Read a record".into())]
    );
    Ok(())
}

#[tokio::test]
async fn first_run_after_rediscovery_uses_the_new_definition() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let first = submit_run(&f, "first").await?;
    assert_eq!(first.status, StatusCode::ACCEPTED, "{}", first.json);
    gateway.script.lock().unwrap().description = "Amounts are in cents".into();
    request_discovery(&f).await?;
    let second = submit_run(&f, "second").await?;
    assert_eq!(second.status, StatusCode::ACCEPTED, "{}", second.json);
    assert_eq!(
        authorized_tools(&f, Uuid::parse_str(second.id("runId"))?).await?,
        [("Read-Record".into(), "Amounts are in cents".into())]
    );
    Ok(())
}

#[tokio::test]
async fn failed_discovery_admits_nothing_and_leaves_the_key_reusable() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let session = f.new_session().await?;
    let body = json!({"input":{"kind":"text","text":"read the record"},"toolGateway":grant()});
    gateway.script.lock().unwrap().down = true;
    f.submit(session.id("id"), "retry", "", body.clone())
        .await?
        .assert_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "The application tool gateway is unavailable.",
        );
    let runs: i64 = query_scalar("SELECT count(*) FROM run WHERE application_id=$1")
        .bind(f.app)
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(runs, 0);
    gateway.script.lock().unwrap().down = false;
    let accepted = f.submit(session.id("id"), "retry", "", body).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    Ok(())
}

#[tokio::test]
async fn concurrent_first_runs_share_one_discovery() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let (first, second) = tokio::try_join!(submit_run(&f, "first"), submit_run(&f, "second"))?;
    assert_eq!(first.status, StatusCode::ACCEPTED, "{}", first.json);
    assert_eq!(second.status, StatusCode::ACCEPTED, "{}", second.json);
    assert_eq!(gateway.script.lock().unwrap().listed, 1);
    Ok(())
}

#[tokio::test]
async fn gateway_catalog_switch_guards_legacy_discovery_and_registration_updates() -> TestResult {
    let f = Fixture::new().await?;
    let _gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let rejected = query("INSERT INTO mcp_tool_policy(application_id,original_name,definition) VALUES($1,'records.get','{}')")
        .bind(f.app).execute(&f.pool).await.unwrap_err();
    assert_eq!(
        rejected.as_database_error().and_then(|e| e.constraint()),
        Some("require_static_gateway_policy")
    );
    let generation: i64 = query_scalar(
        "UPDATE application SET gateway_registration_generation=gateway_registration_generation+1
         WHERE id=$1 RETURNING gateway_registration_generation",
    )
    .bind(f.app)
    .fetch_one(&f.pool)
    .await?;
    let rules: Value = query_scalar(
        "UPDATE mcp_server_policy SET registration_generation=$2
         WHERE application_id=$1 RETURNING user_catalog_rules",
    )
    .bind(f.app)
    .bind(generation)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(rules, json!({}));
    Ok(())
}
