use super::*;

async fn configure_with(
    fixture: &Fixture,
    id: Uuid,
    issuer: &str,
    client: &OAuthClient<'_>,
) -> TestResult<OAuthWrite> {
    let target = OAuthTarget {
        issuer,
        resource: RESOURCE,
        scopes: &["read".to_owned()],
        issuer_in_callback: true,
    };
    Ok(oauth::configure_server(&fixture.pool, fixture.id, id, &target, client).await?)
}

#[tokio::test]
async fn a_registered_client_is_kept_while_its_issuer_and_secret_last() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = server(&fixture, "tracker").await?;
    oauth::add_return_uri(&fixture.pool, fixture.id, RETURN).await?;
    let expires = Utc::now() + Duration::days(30);
    let registered = OAuthClient::Dynamic {
        client_id: "dyn-1",
        client_secret: Some("dyn-secret"),
        token_endpoint_auth_method: TokenEndpointAuthMethod::ClientSecretBasic,
        secret_expires_at: Some(expires),
    };
    assert_eq!(
        configure_with(&fixture, id, ISSUER, &registered).await?,
        OAuthWrite::Saved
    );
    let saved = oauth::server_oauth(&fixture.pool, fixture.id, id)
        .await?
        .ok_or("the OAuth settings were not saved")?;
    assert_eq!(
        (
            saved.client_kind.as_str(),
            saved.client_id.as_str(),
            saved.has_client_secret
        ),
        ("dynamic", "dyn-1", true)
    );
    assert_eq!(
        saved.client_secret_expires_at.map(|at| at.timestamp()),
        Some(expires.timestamp())
    );
    let sealed: String = query_scalar(
        "SELECT sealed_client_secret FROM mcp_oauth_client WHERE application_id = $1 AND server_id = $2",
    )
    .bind(fixture.id.0)
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(sealed.starts_with("v1.") && !sealed.contains("dyn-secret"));

    assert_eq!(
        oauth::reusable_registration(&fixture.pool, fixture.id, id, ISSUER, true)
            .await?
            .as_deref(),
        Some("dyn-1")
    );
    assert!(
        oauth::reusable_registration(&fixture.pool, fixture.id, id, ISSUER, false)
            .await?
            .is_none(),
        "a registration belongs to its callback mode"
    );
    assert!(
        oauth::reusable_registration(
            &fixture.pool,
            fixture.id,
            id,
            "https://other.example.com",
            true
        )
        .await?
        .is_none(),
        "a registration belongs to its issuer"
    );

    let connection = connect(&fixture, id, "mine", "access-1", Duration::hours(1)).await?;
    let keep = OAuthClient::KeepDynamic { client_id: "dyn-1" };
    assert_eq!(
        configure_with(&fixture, id, ISSUER, &keep).await?,
        OAuthWrite::Saved
    );
    assert_eq!(
        token(&fixture, connection).await?.as_deref(),
        Some("access-1"),
        "keeping the registered client keeps the grant"
    );
    let still: (String, bool) = sqlx::query_as(
        "SELECT client_id, sealed_client_secret IS NOT NULL FROM mcp_oauth_client
          WHERE application_id = $1 AND server_id = $2",
    )
    .bind(fixture.id.0)
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(still, ("dyn-1".to_owned(), true));

    for (issuer, client_id) in [("https://other.example.com", "dyn-1"), (ISSUER, "dyn-0")] {
        let stale = OAuthClient::KeepDynamic { client_id };
        assert_eq!(
            configure_with(&fixture, id, issuer, &stale).await?,
            OAuthWrite::ClientChanged
        );
    }
    assert_eq!(
        token(&fixture, connection).await?.as_deref(),
        Some("access-1"),
        "a refused keep changes nothing"
    );

    Ok(())
}

#[tokio::test]
async fn a_registration_whose_secret_is_about_to_expire_is_replaced() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = server(&fixture, "tracker").await?;
    oauth::add_return_uri(&fixture.pool, fixture.id, RETURN).await?;
    let registered = OAuthClient::Dynamic {
        client_id: "dyn-1",
        client_secret: Some("dyn-secret"),
        token_endpoint_auth_method: TokenEndpointAuthMethod::ClientSecretBasic,
        secret_expires_at: Some(Utc::now() + Duration::days(30)),
    };
    assert_eq!(
        configure_with(&fixture, id, ISSUER, &registered).await?,
        OAuthWrite::Saved
    );
    let connection = connect(&fixture, id, "mine", "access-1", Duration::hours(1)).await?;
    query(
        "UPDATE mcp_oauth_client SET client_secret_expires_at = clock_timestamp() + interval '1 hour'
          WHERE application_id = $1 AND server_id = $2",
    )
    .bind(fixture.id.0)
    .bind(id)
    .execute(&fixture.pool)
    .await?;
    assert!(
        oauth::reusable_registration(&fixture.pool, fixture.id, id, ISSUER, true)
            .await?
            .is_none(),
        "a secret about to expire is registered again"
    );
    let renewed = OAuthClient::Dynamic {
        client_id: "dyn-2",
        client_secret: None,
        token_endpoint_auth_method: TokenEndpointAuthMethod::None,
        secret_expires_at: None,
    };
    assert_eq!(
        configure_with(&fixture, id, ISSUER, &renewed).await?,
        OAuthWrite::Saved
    );
    assert_eq!(
        status(&fixture, connection).await?,
        ("reauthorization_required".to_owned(), true),
        "a new registration retires grants of the old client"
    );
    Ok(())
}

#[tokio::test]
async fn tokens_of_a_consent_whose_client_was_removed_are_still_revoked() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let ticket = format!("ticket-{}", Uuid::now_v7());
    let state = format!("state-{}", Uuid::now_v7());
    assert!(matches!(
        oauth::start_connect(&fixture.pool, &request(&fixture, id, "mine", &ticket)).await?,
        ConnectOutcome::Started { .. }
    ));
    oauth::redeem_ticket(&fixture.pool, &ticket, &state)
        .await?
        .ok_or("the ticket was refused")?;
    let attempt = oauth::take_callback(&fixture.pool, &state)
        .await?
        .ok_or("the callback was refused")?;
    query("DELETE FROM mcp_server WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    let late = tokens("access-late", Some("refresh-late"), Duration::hours(1));
    assert!(!oauth::complete_connect(&fixture.pool, &attempt, &late).await?);
    oauth::abandon_tokens(&fixture.pool, &attempt, "access-late", Some("refresh-late")).await?;
    let queued = oauth::due_revocations(&fixture.pool, Some(fixture.id), 10).await?;
    let [abandoned] = queued.as_slice() else {
        return Err(format!("expected one queued revocation, got {}", queued.len()).into());
    };
    assert!(abandoned.is_refresh_token);
    assert_eq!(abandoned.token.as_str(), "refresh-late");
    assert_eq!(
        abandoned
            .client
            .client_secret
            .as_deref()
            .map(String::as_str),
        Some("client-secret"),
        "the queued client is the one the consent used"
    );
    Ok(())
}
