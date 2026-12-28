use super::*;

#[tokio::test]
async fn profiles_golden_and_application_authentication() -> TestResult {
    let fixture = Fixture::new().await?;
    let path = "/v1/profiles";
    for value in [None, Some("Bearer invalid"), Some("bearer invalid")] {
        let mut request = Request::get(path).header("x-request-id", "caller-id");
        if let Some(value) = value {
            request = request.header("authorization", value);
        }
        let response = call(&fixture.router, request, None).await?;
        response.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "A valid API key is required.",
        );
        assert_ne!(response.headers["x-request-id"], "caller-id");
    }

    let response = call(
        &fixture.router,
        Request::get(path).header("authorization", format!("Bearer {}", fixture.key)),
        None,
    )
    .await?;
    assert_eq!(response.status, StatusCode::OK, "{}", response.json);
    let state = &response.json["profiles"][0]["state"];
    assert!(matches!(
        state.as_str(),
        Some("configured" | "auth_required")
    ));
    assert_eq!(
        response.json,
        json!({ "profiles": [{
        "id": fixture.profile, "revision": 1, "kind": "agent", "displayName": "API test",
        "state": state, "availability": "unavailable",
        "capabilities": {
            "textStreaming": true, "imageInput": false, "tools": true, "approvals": false,
            "structuredOutput": true
        },
        "limitEnforcement": { "deadlineMs": "worker_enforced_bounded", "maxOutputTokens": "provider_enforced" },
        "models": { "default": "fixture", "allowed": ["other"] }
    }] })
    );
    let (_, key) = application(&fixture.pool).await?;
    let response = call(
        &fixture.router,
        Request::get(path).header("authorization", format!("Bearer {key}")),
        None,
    )
    .await?;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.json, json!({ "profiles": [] }));
    Ok(())
}

#[tokio::test]
async fn chatgpt_profile_rejects_requested_max_output_tokens() -> TestResult {
    let fixture = Fixture::new().await?;
    query("UPDATE application SET allow_subscription = true WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    query("UPDATE profile_revision SET credential_ref = $1 WHERE profile_id = $2")
        .bind(format!("chatgpt:{}", fixture.profile))
        .bind(&fixture.profile)
        .execute(&fixture.pool)
        .await?;
    let profiles = call(
        &fixture.router,
        fixture.request("GET", "/v1/profiles"),
        None,
    )
    .await?;
    assert_eq!(profiles.status, StatusCode::OK);
    assert_eq!(
        profiles.json["profiles"][0]["limitEnforcement"]["maxOutputTokens"],
        "unsupported"
    );
    let session = fixture.new_session().await?;
    let session = session.json["id"].as_str().ok_or("expected a session id")?;
    fixture
        .submit(
            session,
            "chatgpt-limit",
            "",
            json!({"input": {"kind": "text", "text": "hello"}, "limits": {"maxOutputTokens": 200}}),
        )
        .await?
        .assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_capability",
            "The profile cannot enforce maxOutputTokens.",
        );
    Ok(())
}

#[tokio::test]
async fn profiles_follow_live_worker_availability() -> TestResult {
    let fixture = Fixture::new().await?;
    query(
        "WITH credential AS (
             INSERT INTO provider_key (name, provider, hint, key_id, sealed_secret, updated_at)
             VALUES ($2, 'openai', 'test', $2, 'fixture', now()) RETURNING name
         )
         UPDATE profile_revision pr SET credential_ref = 'apikey:' || credential.name
         FROM application_profile ap, credential
         WHERE ap.application_id = $1 AND pr.profile_id = ap.profile_id",
    )
    .bind(fixture.app)
    .bind(&fixture.profile)
    .execute(&fixture.pool)
    .await?;
    let worker = Uuid::now_v7();
    patina_store::execution::WorkerRegistration {
        instance_id: worker,
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    }
    .heartbeat(&fixture.pool, 60000)
    .await?;
    for (credential_resolved, expected_state, expected_availability) in [
        (false, "auth_required", "unavailable"),
        (true, "healthy", "available"),
    ] {
        query(
            "UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina}',(adapters->'patina')||($2::jsonb->'patina')) WHERE instance_id=$1",
        )
        .bind(worker)
        .bind(json!({ "patina": { "credentialResolved": credential_resolved, "providerKeyId": fixture.profile } }))
        .execute(&fixture.pool)
        .await?;
        let response = call(
            &fixture.router,
            fixture.request("GET", "/v1/profiles"),
            None,
        )
        .await?;
        assert_eq!(response.status, StatusCode::OK, "{}", response.json);
        assert_eq!(response.json["profiles"][0]["state"], expected_state);
        assert_eq!(
            response.json["profiles"][0]["availability"],
            expected_availability
        );
    }
    query(
        "WITH account AS (
             INSERT INTO subscription_account (name, provider, status, sealed_auth, access_expires_at)
             VALUES ($2, 'chatgpt', 'active', 'fixture', now() + interval '1 hour') RETURNING name
         )
         UPDATE profile_revision pr SET credential_ref = 'chatgpt:' || account.name
         FROM application_profile ap, account
         WHERE ap.application_id = $1 AND pr.profile_id = ap.profile_id",
    )
    .bind(fixture.app)
    .bind(&fixture.profile)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina}',(adapters->'patina')||($2::jsonb->'patina')) WHERE instance_id=$1")
        .bind(worker)
        .bind(json!({"patina": {"subscriptionsResolved": true}}))
        .execute(&fixture.pool)
        .await?;
    let response = call(
        &fixture.router,
        fixture.request("GET", "/v1/profiles"),
        None,
    )
    .await?;
    assert_eq!(response.json["profiles"][0]["state"], "healthy");
    query("UPDATE worker_registration SET draining = true WHERE instance_id = $1")
        .bind(worker)
        .execute(&fixture.pool)
        .await?;
    let response = call(
        &fixture.router,
        fixture.request("GET", "/v1/profiles"),
        None,
    )
    .await?;
    assert_eq!(response.status, StatusCode::OK);
    let profile = &response.json["profiles"][0];
    assert_eq!(profile["availability"], "unavailable");
    assert!(matches!(
        profile["state"].as_str(),
        Some("configured" | "auth_required")
    ));
    Ok(())
}
