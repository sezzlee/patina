use super::*;

#[tokio::test]
async fn external_oauth_grants_retire_when_the_target_or_client_changes() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let connection = connect(&fixture, id, "mine", "access-1", Duration::hours(1)).await?;
    configure(&fixture, id, ISSUER, "router").await?;
    assert_eq!(
        token(&fixture, connection).await?.as_deref(),
        Some("access-1"),
        "a new secret for the same client keeps the grant"
    );
    configure(&fixture, id, ISSUER, "another-client").await?;
    assert_eq!(
        status(&fixture, connection).await?,
        ("reauthorization_required".to_owned(), true)
    );

    let reconnected = connect(&fixture, id, "mine", "access-2", Duration::hours(1)).await?;
    assert_eq!(
        reconnected, connection,
        "authorizing again reuses the connection"
    );
    assert_eq!(
        token(&fixture, connection).await?.as_deref(),
        Some("access-2")
    );

    let ticket = format!("ticket-{}", Uuid::now_v7());
    assert!(matches!(
        oauth::start_connect(&fixture.pool, &request(&fixture, id, "mine", &ticket)).await?,
        ConnectOutcome::Started { .. }
    ));
    let moved = format!("state-{}", Uuid::now_v7());
    oauth::redeem_ticket(&fixture.pool, &ticket, &moved)
        .await?
        .ok_or("the ticket was refused")?;
    configure(
        &fixture,
        id,
        "https://other-auth.example.com",
        "another-client",
    )
    .await?;
    assert_eq!(
        status(&fixture, connection).await?,
        ("reauthorization_required".to_owned(), true)
    );
    assert!(
        oauth::take_callback(&fixture.pool, &moved).await?.is_none(),
        "consent in flight against the old target is retired"
    );

    assert_eq!(
        oauth::remove_server_oauth(&fixture.pool, fixture.id, id).await?,
        OAuthRemoval::Removed
    );
    assert!(
        oauth::server_oauth(&fixture.pool, fixture.id, id)
            .await?
            .is_none()
    );
    assert_eq!(status(&fixture, connection).await?.0, "disconnected");
    Ok(())
}

#[tokio::test]
async fn a_moved_server_is_not_authorized_against_its_old_target() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    query("UPDATE mcp_server SET url = 'https://moved.example.com/mcp' WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    let ticket = format!("ticket-{}", Uuid::now_v7());
    assert!(matches!(
        oauth::start_connect(&fixture.pool, &request(&fixture, id, "mine", &ticket)).await?,
        ConnectOutcome::NotAvailable
    ));
    let written = oauth::configure_server(
        &fixture.pool,
        fixture.id,
        id,
        &OAuthTarget {
            issuer: ISSUER,
            resource: RESOURCE,
            scopes: &[],
            issuer_in_callback: true,
        },
        &OAuthClient::Preregistered {
            client_id: "router",
            client_secret: None,
            token_endpoint_auth_method: TokenEndpointAuthMethod::None,
        },
    )
    .await?;
    assert_eq!(written, OAuthWrite::ServerChanged);
    Ok(())
}

#[tokio::test]
async fn origin_prefix_resource_and_client_secret_post_round_trip_through_store() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = server(&fixture, "slack").await?;
    oauth::add_return_uri(&fixture.pool, fixture.id, RETURN).await?;

    let partial = oauth::configure_server(
        &fixture.pool,
        fixture.id,
        id,
        &OAuthTarget {
            issuer: ISSUER,
            resource: "https://mcp.example.com/m",
            scopes: &["read".to_owned()],
            issuer_in_callback: false,
        },
        &OAuthClient::Preregistered {
            client_id: "c-post",
            client_secret: Some("s-post"),
            token_endpoint_auth_method: TokenEndpointAuthMethod::ClientSecretPost,
        },
    )
    .await?;
    assert_eq!(partial, OAuthWrite::ServerChanged);

    let saved = oauth::configure_server(
        &fixture.pool,
        fixture.id,
        id,
        &OAuthTarget {
            issuer: ISSUER,
            resource: "https://mcp.example.com",
            scopes: &["read".to_owned()],
            issuer_in_callback: false,
        },
        &OAuthClient::Preregistered {
            client_id: "c-post",
            client_secret: Some("s-post"),
            token_endpoint_auth_method: TokenEndpointAuthMethod::ClientSecretPost,
        },
    )
    .await?;
    assert_eq!(saved, OAuthWrite::Saved);

    let settings = oauth::server_oauth(&fixture.pool, fixture.id, id)
        .await?
        .ok_or("missing server oauth")?;
    assert!(!settings.issuer_in_callback);
    assert_eq!(settings.resource, "https://mcp.example.com");

    let ticket = format!("ticket-{}", Uuid::now_v7());
    let state = format!("state-{}", Uuid::now_v7());
    let ConnectOutcome::Started { connection_id, .. } =
        oauth::start_connect(&fixture.pool, &request(&fixture, id, "mine", &ticket)).await?
    else {
        return Err("start_connect did not start".into());
    };
    let redeemed = oauth::redeem_ticket(&fixture.pool, &ticket, &state)
        .await?
        .ok_or("redeem_ticket refused")?;
    assert!(!redeemed.issuer_in_callback);

    let attempt = oauth::take_callback(&fixture.pool, &state)
        .await?
        .ok_or("take_callback refused")?;
    assert!(!attempt.issuer_in_callback);
    assert_eq!(
        attempt.client.token_endpoint_auth_method,
        TokenEndpointAuthMethod::ClientSecretPost
    );

    assert!(
        oauth::complete_connect(
            &fixture.pool,
            &attempt,
            &NewTokens {
                access_token: "acc-1",
                refresh_token: Some("ref-1"),
                access_expires_at: Some(Utc::now() - Duration::minutes(1)),
                granted_scopes: &["read".to_owned()],
            },
        )
        .await?
    );
    let ConnectionToken::NeedsRefresh(refresh_ticket) =
        oauth::connection_token(&fixture.pool, fixture.id, connection_id).await?
    else {
        return Err("expired token should need refresh".into());
    };
    assert_eq!(
        refresh_ticket.client.token_endpoint_auth_method,
        TokenEndpointAuthMethod::ClientSecretPost
    );

    assert!(oauth::disconnect(&fixture.pool, fixture.id, "mine", "actor", connection_id).await?);
    let due = oauth::due_revocations(&fixture.pool, Some(fixture.id), 10).await?;
    let revocation = due
        .iter()
        .find(|item| item.connection_id == connection_id)
        .ok_or("missing queued revocation")?;
    assert_eq!(
        revocation.client.token_endpoint_auth_method,
        TokenEndpointAuthMethod::ClientSecretPost
    );
    Ok(())
}

#[tokio::test]
async fn plugin_url_change_retires_oauth_grants_and_requires_setup_again() -> TestResult {
    use patina_contracts::admin::PluginSetup;
    use patina_store::plugins::{self, PluginWrite};
    let fixture = Fixture::new(4, None).await?;
    let (pool, app) = (&fixture.pool, fixture.id);
    let mut version = plugins::PluginVersion {
        name: "tracker",
        marketplace: "example/catalog",
        repository: "example/tools",
        path: "",
        commit: &"a".repeat(40),
        description: None,
        version: None,
        unsupported: &[],
    };
    let mut tx = plugins::begin(pool, app, None, &version, &[], &[])
        .await?
        .map_err(|e| format!("{e:?}"))?;
    let id = Uuid::now_v7();
    let client = OAuthClient::MetadataDocument {
        client_id: "https://router.example/client.json",
    };
    let target = OAuthTarget {
        issuer: ISSUER,
        resource: RESOURCE,
        scopes: &[],
        issuer_in_callback: true,
    };
    assert_eq!(
        tx.server(&plugins::Server {
            id,
            key: "tracker",
            name: "tracker",
            url: RESOURCE,
            headers: &[],
            status: PluginSetup::NeedsOauthClient,
            redirect_uri: None,
            oauth: Some((target, client))
        })
        .await?,
        PluginWrite::Saved
    );
    tx.commit().await?;
    oauth::add_return_uri(pool, app, RETURN).await?;
    let connection = connect(&fixture, id, "tenant", "access", Duration::hours(1)).await?;
    query(
        "UPDATE mcp_server SET allow_writes = true, max_concurrent_calls = 9,
            tool_ceiling = '{\"mode\":\"allowlist\",\"tools\":[\"read\"]}'
            WHERE application_id = $1 AND id = $2",
    )
    .bind(app.0)
    .bind(id)
    .execute(pool)
    .await?;
    let installed = plugins::list(pool, app, None)
        .await?
        .pop()
        .ok_or("missing plugin")?;
    assert_eq!(installed.servers[0].status, PluginSetup::Enabled);
    let next = "b".repeat(40);
    version.commit = &next;
    let mut tx = plugins::begin(
        pool,
        app,
        Some(&installed),
        &version,
        &[],
        &["tracker".into()],
    )
    .await?
    .map_err(|e| format!("{e:?}"))?;
    assert_eq!(
        tx.change_url(id, "https://example.com/other", &[]).await?,
        PluginWrite::Saved
    );
    tx.commit().await?;
    assert_eq!(
        status(&fixture, connection).await?,
        ("disconnected".into(), true)
    );
    assert!(oauth::server_oauth(pool, app, id).await?.is_none());
    let updated = plugins::list(pool, app, Some(installed.id))
        .await?
        .pop()
        .ok_or("missing plugin")?;
    assert_eq!(updated.servers[0].status, PluginSetup::UrlChanged);
    let server = patina_store::gateway::external::get_server(pool, app, id)
        .await?
        .ok_or("missing server")?;
    assert!(!server.allow_writes);
    assert_eq!(server.max_concurrent_calls, 4);
    assert_eq!(
        serde_json::to_value(server.tool_ceiling)?,
        serde_json::json!({"mode":"all"})
    );
    assert_eq!(
        plugins::uninstall(pool, app, &updated).await?,
        PluginWrite::Saved
    );
    Ok(())
}
