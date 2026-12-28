use super::*;

#[tokio::test]
async fn mcp_servers_are_registered_per_application() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = admin(&fixture);
    let root = format!("{ADMIN_PATH}/{}/mcp-servers", fixture.app);
    let body = json!({"name": "docs", "url": "https://mcp.example/mcp"});
    let created = call(&router, request("POST", &root), Some(body.clone())).await?;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.json);
    assert_eq!(created.json["toolCeiling"], json!({"mode": "all"}));
    assert_eq!(created.json["authModes"], json!(["caller_bearer"]));
    assert_eq!(
        created.json["allowWrites"], false,
        "writes are off until an operator allows them"
    );
    let server = created.json["id"].as_str().unwrap_or_default().to_owned();
    let path = format!("{root}/{server}");

    let taken = call(&router, request("POST", &root), Some(body)).await?;
    assert_eq!(taken.status, StatusCode::CONFLICT);
    let plain = json!({"name": "plain", "url": "http://mcp.example/mcp"});
    let refused = call(&router, request("POST", &root), Some(plain)).await?;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);

    let changes = json!({
        "enabled": false, "allowWrites": true,
        "toolCeiling": {"mode": "allowlist", "tools": ["search"]},
    });
    let patched = call(&router, request("PATCH", &path), Some(changes)).await?;
    assert_eq!(patched.status, StatusCode::OK);
    assert_eq!(patched.json["enabled"], false);
    assert_eq!(patched.json["allowWrites"], true);
    let listed = call(&router, request("GET", &root), None).await?;
    assert_eq!(listed.json["servers"].as_array().map(Vec::len), Some(1));

    let foreign = format!("{ADMIN_PATH}/{}/mcp-servers/{server}", other.app);
    for method in ["GET", "DELETE"] {
        let reply = call(&router, request(method, &foreign), None).await?;
        assert_eq!(reply.status, StatusCode::NOT_FOUND);
    }
    let deleted = call(&router, request("DELETE", &path), None).await?;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    let gone = call(&router, request("GET", &path), None).await?;
    assert_eq!(gone.status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn mcp_oauth_return_uris_and_settings_stay_with_their_application() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = admin(&fixture);
    let uris = format!("{ADMIN_PATH}/{}/mcp-oauth/return-uris", fixture.app);
    let body = json!({"uri": "https://app.example/connected"});
    let added = call(&router, request("POST", &uris), Some(body.clone())).await?;
    assert_eq!(added.status, StatusCode::CREATED, "{}", added.json);
    let again = call(&router, request("POST", &uris), Some(body)).await?;
    assert_eq!(again.json["id"], added.json["id"]);
    for uri in [
        "http://app.example/connected",
        "https://app.example/#x",
        "https://u@app.example/",
    ] {
        let refused = call(&router, request("POST", &uris), Some(json!({"uri": uri}))).await?;
        assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{uri}");
    }
    let listed = call(&router, request("GET", &uris), None).await?;
    assert_eq!(listed.json["returnUris"].as_array().map(Vec::len), Some(1));
    let id = added.json["id"].as_str().unwrap_or_default();
    let foreign = format!("{ADMIN_PATH}/{}/mcp-oauth/return-uris/{id}", other.app);
    let hidden = call(&router, request("DELETE", &foreign), None).await?;
    assert_eq!(hidden.status, StatusCode::NOT_FOUND);
    let deleted = call(&router, request("DELETE", &format!("{uris}/{id}")), None).await?;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);

    let root = format!("{ADMIN_PATH}/{}/mcp-servers", fixture.app);
    let server = json!({"name": "docs", "url": "https://mcp.example/mcp"});
    let created = call(&router, request("POST", &root), Some(server)).await?;
    let oauth = format!(
        "{root}/{}/oauth",
        created.json["id"].as_str().unwrap_or_default()
    );
    for method in ["GET", "DELETE"] {
        let reply = call(&router, request(method, &oauth), None).await?;
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{method}");
    }
    let unregistered = call(
        &router,
        request("PUT", &oauth),
        Some(json!({"clientSecret": "secret"})),
    )
    .await?;
    assert_eq!(
        unregistered.status,
        StatusCode::BAD_REQUEST,
        "{}",
        unregistered.json
    );
    Ok(())
}

#[tokio::test]
async fn mcp_oauth_settings_expose_redirect_uri_for_rfc9207_and_per_issuer_servers() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let root = format!("{ADMIN_PATH}/{}/mcp-servers", fixture.app);
    let created = call(
        &router,
        request("POST", &root),
        Some(json!({"name": "docs", "url": "https://mcp.example/mcp"})),
    )
    .await?;
    let server_id: uuid::Uuid = created.json["id"].as_str().unwrap_or_default().parse()?;
    let oauth = format!("{root}/{server_id}/oauth");

    let legacy_issuer = "https://auth.example";
    let saved = patina_store::gateway::oauth::configure_server(
        &fixture.pool,
        patina_contracts::ApplicationId(fixture.app),
        server_id,
        &patina_store::gateway::oauth::OAuthTarget {
            issuer: legacy_issuer,
            resource: "https://mcp.example",
            scopes: &["read".to_owned()],
            issuer_in_callback: true,
        },
        &patina_store::gateway::oauth::OAuthClient::Preregistered {
            client_id: "c1",
            client_secret: Some("s1"),
            token_endpoint_auth_method:
                patina_tools::mcp::oauth::TokenEndpointAuthMethod::ClientSecretBasic,
        },
    )
    .await?;
    assert_eq!(saved, patina_store::gateway::oauth::OAuthWrite::Saved);
    let legacy_view = call(&router, request("GET", &oauth), None).await?;
    assert_eq!(legacy_view.status, StatusCode::OK, "{}", legacy_view.json);
    assert_eq!(legacy_view.json["hasClientSecret"], true);
    assert_eq!(legacy_view.json["issuerInCallback"], true);
    assert!(legacy_view.json.get("clientSecret").is_none());
    let expected_legacy = std::env::var("ROUTER_PUBLIC_URL")
        .ok()
        .map(|base| format!("{}/oauth/mcp/callback", base.trim_end_matches('/')));
    assert_eq!(
        legacy_view.json["redirectUri"].as_str().map(str::to_owned),
        expected_legacy
    );

    let no_iss_issuer = "https://no-iss.example";
    let saved = patina_store::gateway::oauth::configure_server(
        &fixture.pool,
        patina_contracts::ApplicationId(fixture.app),
        server_id,
        &patina_store::gateway::oauth::OAuthTarget {
            issuer: no_iss_issuer,
            resource: "https://mcp.example",
            scopes: &["read".to_owned()],
            issuer_in_callback: false,
        },
        &patina_store::gateway::oauth::OAuthClient::Preregistered {
            client_id: "c2",
            client_secret: Some("s2"),
            token_endpoint_auth_method:
                patina_tools::mcp::oauth::TokenEndpointAuthMethod::ClientSecretPost,
        },
    )
    .await?;
    assert_eq!(saved, patina_store::gateway::oauth::OAuthWrite::Saved);
    let per_issuer_view = call(&router, request("GET", &oauth), None).await?;
    assert_eq!(
        per_issuer_view.status,
        StatusCode::OK,
        "{}",
        per_issuer_view.json
    );
    let key = patina_tools::mcp::oauth::issuer_callback_key(
        &patina_tools::mcp::oauth::Issuer::parse(no_iss_issuer)?,
    );
    let expected_per_issuer = std::env::var("ROUTER_PUBLIC_URL")
        .ok()
        .map(|base| format!("{}/oauth/mcp/callback/{key}", base.trim_end_matches('/')));
    assert_eq!(
        per_issuer_view.json["redirectUri"]
            .as_str()
            .map(str::to_owned),
        expected_per_issuer
    );
    assert_eq!(per_issuer_view.json["issuerInCallback"], false);
    let disabled = call(
        &router,
        request("PATCH", &format!("{root}/{server_id}")),
        Some(json!({"authModes": ["none"]})),
    )
    .await?;
    assert_eq!(disabled.status, StatusCode::OK);
    assert_eq!(disabled.json["oauthConfigured"], true);
    let removed = call(&router, request("DELETE", &oauth), None).await?;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    let missing = call(&router, request("GET", &oauth), None).await?;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    Ok(())
}
