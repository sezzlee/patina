use super::*;

#[tokio::test]
async fn external_oauth_refresh_is_leased_to_one_caller() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let connection = connect(&fixture, id, "mine", "access-1", Duration::seconds(30)).await?;
    let ConnectionToken::NeedsRefresh(ticket) =
        oauth::connection_token(&fixture.pool, fixture.id, connection).await?
    else {
        return Err("a token about to expire must be refreshed".into());
    };
    assert_eq!(
        ticket.refresh_token.as_deref().map(String::as_str),
        Some("refresh-1")
    );
    assert_eq!(ticket.scopes, Vec::<String>::new());
    assert_eq!(
        ticket.client.client_secret.as_deref().map(String::as_str),
        Some("client-secret")
    );
    assert_eq!(
        token(&fixture, connection).await?.as_deref(),
        Some("access-1"),
        "while another caller refreshes, the still valid token serves"
    );
    assert!(oauth::mark_refresh_sent(&fixture.pool, &ticket).await?);
    let renewed: bool = query_scalar(
        "SELECT refresh_until - refresh_sent_at >= $2 FROM mcp_oauth_connection WHERE id = $1",
    )
    .bind(connection)
    .bind(oauth::REFRESH_LEASE)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(
        renewed,
        "a sent refresh holds a whole lease from the moment it is sent"
    );
    let refreshed = tokens("access-2", None, Duration::hours(1));
    let stored =
        oauth::finish_refresh(&fixture.pool, &ticket, &RefreshResult::Refreshed(refreshed)).await?;
    assert_eq!(stored.as_deref().map(String::as_str), Some("access-2"));
    assert!(
        oauth::finish_refresh(
            &fixture.pool,
            &ticket,
            &RefreshResult::Refreshed(tokens("access-3", None, Duration::hours(1)))
        )
        .await?
        .is_none(),
        "a finished lease stores nothing more"
    );
    assert_eq!(
        token(&fixture, connection).await?.as_deref(),
        Some("access-2")
    );

    query("UPDATE mcp_oauth_connection SET access_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1")
        .bind(connection)
        .execute(&fixture.pool)
        .await?;
    let ConnectionToken::NeedsRefresh(ticket) =
        oauth::connection_token(&fixture.pool, fixture.id, connection).await?
    else {
        return Err("an expired token must be refreshed".into());
    };
    assert_eq!(
        ticket.refresh_token.as_deref().map(String::as_str),
        Some("refresh-1"),
        "a refresh without rotation keeps the old refresh token"
    );
    assert_eq!(
        token(&fixture, connection).await?.as_deref(),
        Some("refreshing"),
        "an expired token under another caller's lease waits for that caller"
    );
    oauth::finish_refresh(&fixture.pool, &ticket, &RefreshResult::Failed).await?;
    let ConnectionToken::NeedsRefresh(ticket) =
        oauth::connection_token(&fixture.pool, fixture.id, connection).await?
    else {
        return Err("a failed refresh that was never sent releases its lease".into());
    };
    oauth::finish_refresh(&fixture.pool, &ticket, &RefreshResult::Revoked).await?;
    assert_eq!(
        status(&fixture, connection).await?,
        ("reauthorization_required".to_owned(), true)
    );
    assert!(token(&fixture, connection).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn a_refresh_that_returns_after_disconnect_revokes_its_rotated_token() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let connection = connect(&fixture, id, "mine", "access-1", Duration::seconds(30)).await?;
    let ConnectionToken::NeedsRefresh(ticket) =
        oauth::connection_token(&fixture.pool, fixture.id, connection).await?
    else {
        return Err("a token about to expire must be refreshed".into());
    };
    assert!(oauth::mark_refresh_sent(&fixture.pool, &ticket).await?);
    assert!(oauth::disconnect(&fixture.pool, fixture.id, "mine", "actor", connection).await?);
    query("DELETE FROM mcp_oauth_revocation WHERE application_id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let rotated = tokens("access-2", Some("refresh-2"), Duration::hours(1));
    assert!(
        oauth::finish_refresh(&fixture.pool, &ticket, &RefreshResult::Refreshed(rotated))
            .await?
            .is_none()
    );
    let queued = oauth::due_revocations(&fixture.pool, Some(fixture.id), 10).await?;
    let [orphan] = queued.as_slice() else {
        return Err(format!("expected one queued revocation, got {}", queued.len()).into());
    };
    assert!(orphan.is_refresh_token);
    assert_eq!(orphan.token.as_str(), "refresh-2");
    Ok(())
}
