use super::*;

#[tokio::test]
async fn session_golden_and_strict_validation() -> TestResult {
    let fixture = Fixture::new().await?;
    let response = fixture.new_session().await?;
    assert_eq!(response.status, StatusCode::CREATED, "{}", response.json);
    assert_eq!(
        response.json,
        json!({
            "agent":{"type":"inline","digest":response.json["agent"]["digest"]},"id": response.id("id"), "profileId": fixture.profile, "profileRevision": 1,
            "tenantId": TENANT, "actorId": ACTOR, "createdAt": wire_time(&response.json, "createdAt"),
        })
    );
    let path = "/v1/sessions";
    let body = json!({ "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1}}}, "tenantId": "pretender" });
    let response = call(&fixture.router, fixture.request("POST", path), Some(body)).await?;
    response.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: request.",
    );
    let response = call(
        &fixture.router,
        Request::post(path).header("authorization", format!("Bearer {}", fixture.key)),
        Some(json!({ "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1}}} })),
    )
    .await?;
    response.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The Patina-Tenant and Patina-Actor headers are required.",
    );
    Ok(())
}

#[tokio::test]
async fn rust_box_network_requires_current_application_approval() -> TestResult {
    let fixture = Fixture::new().await?;
    query(
        "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter,
            capabilities, settings, allowed_models, credential_ref, deadline_ms, max_output_tokens)
         SELECT profile_id, 2, adapter_kind, adapter, capabilities,
            settings || '{\"sandboxMode\":\"always\"}', allowed_models, credential_ref,
            deadline_ms, max_output_tokens FROM profile_revision
         WHERE profile_id = $1 AND revision = 1",
    )
    .bind(&fixture.profile)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE application SET max_native_tools = 'full' WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let create = || {
        call(
            &fixture.router,
            fixture.request("POST", "/v1/sessions"),
            Some(json!({
                "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":2}}},
                "policy": {
                    "version": 1,
                    "tools": {"native": "full", "gateway": {"mode": "allowlist", "tools": []}},
                    "network": {"allow": ["example.com"], "packageSources": true},
                },
            })),
        )
    };
    assert_eq!(create().await?.status, StatusCode::FORBIDDEN);
    query("UPDATE application SET box_network_hosts = ARRAY['example.com'] WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(create().await?.status, StatusCode::FORBIDDEN);
    query("UPDATE application SET box_network_package_sources = true WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let session = create().await?;
    assert_eq!(session.status, StatusCode::CREATED, "{}", session.json);
    query("UPDATE application SET box_network_hosts = ARRAY[]::text[] WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let refused = fixture
        .submit(
            session.id("id"),
            "network-revoked",
            "",
            json!({"input": {"kind": "text", "text": "hello"}}),
        )
        .await?;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    assert!(refused.json.to_string().contains("box network"));
    Ok(())
}

#[tokio::test]
async fn session_tool_ceilings_are_independently_optional_but_never_null() -> TestResult {
    let f = Fixture::new().await?;
    for (policy, expected) in [
        (json!({"version":1}), StatusCode::CREATED),
        (json!({"version":1,"tools":{}}), StatusCode::CREATED),
        (
            json!({"version":1,"tools":{"native":"none"}}),
            StatusCode::CREATED,
        ),
        (
            json!({"version":1,"tools":{"gateway":{"mode":"allowlist","tools":[]}}}),
            StatusCode::CREATED,
        ),
        (json!({"version":1,"tools":null}), StatusCode::BAD_REQUEST),
        (
            json!({"version":1,"tools":{"native":null}}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"version":1,"tools":{"gateway":null}}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"version":1,"tools":{"native":"read-only-shell"}}),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let reply = call(&f.router, f.request("POST", "/v1/sessions"), Some(json!({
            "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
            "policy":policy,
        }))).await?;
        assert_eq!(reply.status, expected, "{policy}: {}", reply.json);
    }
    Ok(())
}

#[tokio::test]
async fn create_session_allows_web_search_and_explicit_off() -> TestResult {
    let fixture = Fixture::new().await?;
    let create = |web_search: Option<Value>| {
        let mut tools = json!({"native": "none", "gateway": {"mode": "all"}});
        if let Some(web_search) = web_search {
            tools["webSearch"] = web_search;
        }
        call(
            &fixture.router,
            fixture.request("POST", "/v1/sessions"),
            Some(json!({
                "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1}}},
                "policy": {"version": 1, "tools": tools},
            })),
        )
    };

    let live = create(Some(json!({"mode": "live", "domains": ["example.com"]}))).await?;
    assert_eq!(live.status, StatusCode::CREATED, "{}", live.json);

    let explicit_off = create(Some(json!({"mode": "off"}))).await?;
    assert_eq!(
        explicit_off.status,
        StatusCode::CREATED,
        "{}",
        explicit_off.json
    );

    create(Some(json!({"mode": "off", "domains": ["example.com"]})))
        .await?
        .assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The request is not valid: policy.tools.webSearch.domains.",
        );

    query("UPDATE application SET max_web_search = 'cached' WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let refused_live = create(Some(json!({"mode": "live"}))).await?;
    assert_eq!(refused_live.status, StatusCode::FORBIDDEN);
    assert!(refused_live.json.to_string().contains("web search"));
    assert_eq!(
        create(Some(json!({"mode": "cached"}))).await?.status,
        StatusCode::CREATED
    );
    assert_eq!(create(None).await?.status, StatusCode::CREATED);

    query("UPDATE application SET max_web_search = 'off' WHERE id = $1")
        .bind(fixture.app)
        .execute(&fixture.pool)
        .await?;
    let refused_cached = create(Some(json!({"mode": "cached"}))).await?;
    assert_eq!(refused_cached.status, StatusCode::FORBIDDEN);
    assert!(refused_cached.json.to_string().contains("web search"));
    assert_eq!(
        create(Some(json!({"mode": "off"}))).await?.status,
        StatusCode::CREATED
    );
    assert_eq!(fixture.new_session().await?.status, StatusCode::CREATED);
    Ok(())
}
