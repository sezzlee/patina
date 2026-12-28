use super::*;

#[tokio::test]
async fn changing_queue_limit_preserves_tenant_queue_until_explicit_null() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    let save = |body| call(&router, request("PATCH", &path), Some(body));
    let mut body = json!({"limits":{"maxActiveRuns":4,"maxActiveRunsPerTenant":null,"runQuota":null,"maxQueuedRunsPerTenant":2}});
    assert_eq!(save(body.clone()).await?.status, StatusCode::OK);
    body["limits"]
        .as_object_mut()
        .unwrap()
        .remove("maxQueuedRunsPerTenant");
    body["limits"]["maxQueuedRuns"] = json!(500);
    let updated = save(body.clone()).await?;
    assert_eq!(updated.json["limits"]["maxQueuedRunsPerTenant"], 2);
    for key in ["one", "two"] {
        let session = f.new_session().await?;
        assert_eq!(
            f.submit(session.id("id"), key, "", crate::prompt("hello"))
                .await?
                .status,
            StatusCode::ACCEPTED
        );
    }
    let third = f.new_session().await?;
    let submit = || f.submit(third.id("id"), "three", "", crate::prompt("hello"));
    let blocked = submit().await?;
    assert_eq!(blocked.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(blocked.json["code"], "capacity_exceeded");
    body["limits"]["maxQueuedRunsPerTenant"] = Value::Null;
    assert_eq!(save(body).await?.status, StatusCode::OK);
    assert_eq!(submit().await?.status, StatusCode::ACCEPTED);
    Ok(())
}

#[tokio::test]
async fn stale_settings_cannot_restore_an_old_queue_limit() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let path = format!("{ADMIN_PATH}/{}", f.app);
    let save = |body| call(&router, request("PATCH", &path), Some(body));
    let limits = |queued| json!({"limits":{"maxActiveRuns":4,"maxActiveRunsPerTenant":null,"runQuota":null,"maxQueuedRuns":queued}});
    assert_eq!(save(limits(500)).await?.status, StatusCode::OK);
    let read = || call(&router, request("GET", &path), None);
    let opened = read().await?;
    let mut edit = limits(500);
    edit["limits"]["maxActiveRuns"] = json!(5);
    edit["expectedSettingsVersion"] = opened.json["settingsVersion"].clone();
    assert_eq!(save(limits(100)).await?.status, StatusCode::OK);
    let stale = save(edit.clone()).await?;
    assert_eq!(stale.status, StatusCode::CONFLICT, "{}", stale.json);
    assert_eq!(stale.json["code"], "conflict");
    let fresh = read().await?;
    assert_eq!(fresh.json["limits"]["maxQueuedRuns"], 100);
    edit["expectedSettingsVersion"] = fresh.json["settingsVersion"].clone();
    assert_eq!(save(edit).await?.status, StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn monthly_budget_is_positive_optional_and_protected_by_settings_version() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let path = format!("{ADMIN_PATH}/{}", fixture.app);
    let save = |body| call(&router, request("PATCH", &path), Some(body));
    let opened = call(&router, request("GET", &path), None).await?;
    for invalid in ["0.00", "-1", "1e3", "1.0000000001"] {
        let result = save(json!({"monthlyBudgetUsd":invalid})).await?;
        assert_eq!(result.status, StatusCode::BAD_REQUEST, "{}", result.json);
        assert_eq!(result.json["code"], "invalid_request");
    }
    let set = save(json!({"monthlyBudgetUsd":"12.25"})).await?;
    assert_eq!(set.status, StatusCode::OK, "{}", set.json);
    assert_eq!(set.json["monthlyBudgetUsd"], "12.25");
    let stale = save(
        json!({"monthlyBudgetUsd":null,"expectedSettingsVersion":opened.json["settingsVersion"]}),
    )
    .await?;
    assert_eq!(stale.status, StatusCode::CONFLICT);
    let keep = save(json!({"attentionTimeoutHours":36})).await?;
    assert_eq!(keep.json["monthlyBudgetUsd"], "12.25");
    let cleared = save(json!({"monthlyBudgetUsd":null})).await?;
    assert_eq!(cleared.status, StatusCode::OK);
    let saved = call(&router, request("GET", &path), None).await?;
    assert_eq!(saved.json.get("monthlyBudgetUsd"), Some(&Value::Null));
    Ok(())
}
