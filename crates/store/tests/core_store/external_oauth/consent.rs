use super::*;

#[tokio::test]
async fn external_oauth_consent_uses_its_ticket_and_state_once() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let mut unlisted = request(&fixture, id, "mine", "ticket-unlisted");
    unlisted.return_uri = "https://evil.example.com/";
    assert!(matches!(
        oauth::start_connect(&fixture.pool, &unlisted).await?,
        ConnectOutcome::ReturnUriNotAllowed
    ));
    let ticket = format!("ticket-{}", Uuid::now_v7());
    let ConnectOutcome::Started { connection_id, .. } =
        oauth::start_connect(&fixture.pool, &request(&fixture, id, "mine", &ticket)).await?
    else {
        return Err("the consent attempt did not start".into());
    };
    assert!(
        oauth::redeem_ticket(&fixture.pool, "unknown", "state-x")
            .await?
            .is_none()
    );
    let (first, second) = (
        format!("state-{}", Uuid::now_v7()),
        format!("state-{}", Uuid::now_v7()),
    );
    let redeemed = oauth::redeem_ticket(&fixture.pool, &ticket, &first)
        .await?
        .ok_or("the ticket was refused")?;
    assert_eq!(
        (redeemed.issuer.as_str(), redeemed.resource.as_str()),
        (ISSUER, RESOURCE)
    );
    assert_eq!(redeemed.scopes, ["read"]);
    assert_eq!(
        redeemed.pkce_verifier.as_str(),
        "verifier-0123456789-0123456789-0123456789-01"
    );
    assert!(
        oauth::redeem_ticket(&fixture.pool, &ticket, &second)
            .await?
            .is_none(),
        "a ticket is used once"
    );
    assert!(
        oauth::take_callback(&fixture.pool, &second)
            .await?
            .is_none()
    );
    let attempt = oauth::take_callback(&fixture.pool, &first)
        .await?
        .ok_or("the callback was refused")?;
    assert_eq!(attempt.connection_id, connection_id);
    assert_eq!(attempt.return_uri, RETURN);
    assert_eq!(attempt.client_state.as_deref(), Some("opaque"));
    assert_eq!(attempt.client.client_id, "router");
    assert_eq!(
        attempt.client.client_secret.as_deref().map(String::as_str),
        Some("client-secret")
    );
    assert!(
        oauth::take_callback(&fixture.pool, &first).await?.is_none(),
        "a callback state is used once"
    );
    let new = tokens("access-1", Some("refresh-1"), Duration::hours(1));
    assert!(oauth::complete_connect(&fixture.pool, &attempt, &new).await?);
    assert_eq!(
        token(&fixture, connection_id).await?.as_deref(),
        Some("access-1")
    );
    let listed = oauth::list_connections(&fixture.pool, fixture.id, "mine", "actor").await?;
    assert_eq!(listed.len(), 1);
    assert_eq!(
        (listed[0].id, listed[0].status.as_str()),
        (connection_id, "active")
    );
    Ok(())
}

#[tokio::test]
async fn external_oauth_code_waits_for_its_own_end_user_to_confirm() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let ticket = format!("ticket-{}", Uuid::now_v7());
    let state = format!("state-{}", Uuid::now_v7());
    let ConnectOutcome::Started { connection_id, .. } =
        oauth::start_connect(&fixture.pool, &request(&fixture, id, "victim", &ticket)).await?
    else {
        return Err("the consent attempt did not start".into());
    };
    oauth::redeem_ticket(&fixture.pool, &ticket, &state)
        .await?
        .ok_or("the ticket was refused")?;
    let attempt = oauth::take_callback(&fixture.pool, &state)
        .await?
        .ok_or("the callback was refused")?;
    let confirmation = format!("confirm-{}", Uuid::now_v7());
    assert!(oauth::hold_code(&fixture.pool, &attempt, "code-1", &confirmation).await?);
    assert!(
        !oauth::hold_code(&fixture.pool, &attempt, "code-2", "another").await?,
        "a callback holds one code"
    );
    let owner = |tenant| ConnectionOwner {
        app: fixture.id,
        tenant,
        actor: "actor",
    };
    assert!(
        oauth::take_confirmation(
            &fixture.pool,
            owner("attacker"),
            connection_id,
            &confirmation
        )
        .await?
        .is_none(),
        "another end user cannot confirm the code"
    );
    assert!(
        oauth::take_confirmation(
            &fixture.pool,
            owner("victim"),
            Uuid::now_v7(),
            &confirmation
        )
        .await?
        .is_none()
    );
    let (confirmed, code) =
        oauth::take_confirmation(&fixture.pool, owner("victim"), connection_id, &confirmation)
            .await?
            .ok_or("the owner's confirmation was refused")?;
    assert_eq!(code.as_str(), "code-1");
    assert_eq!(confirmed.connection_id, connection_id);
    assert_eq!(
        confirmed.pkce_verifier.as_str(),
        "verifier-0123456789-0123456789-0123456789-01"
    );
    assert!(
        oauth::take_confirmation(&fixture.pool, owner("victim"), connection_id, &confirmation)
            .await?
            .is_none(),
        "a confirmation is used once"
    );
    let new = tokens("access-1", Some("refresh-1"), Duration::hours(1));
    assert!(oauth::complete_connect(&fixture.pool, &confirmed, &new).await?);
    assert_eq!(
        token(&fixture, connection_id).await?.as_deref(),
        Some("access-1")
    );

    let ticket = format!("ticket-{}", Uuid::now_v7());
    let state = format!("state-{}", Uuid::now_v7());
    oauth::start_connect(&fixture.pool, &request(&fixture, id, "late", &ticket)).await?;
    oauth::redeem_ticket(&fixture.pool, &ticket, &state).await?;
    let attempt = oauth::take_callback(&fixture.pool, &state)
        .await?
        .ok_or("the callback was refused")?;
    let late = format!("confirm-{}", Uuid::now_v7());
    assert!(oauth::hold_code(&fixture.pool, &attempt, "code-3", &late).await?);
    query("UPDATE mcp_oauth_state SET expires_at = clock_timestamp() WHERE id = $1")
        .bind(attempt.attempt)
        .execute(&fixture.pool)
        .await?;
    assert!(
        oauth::take_confirmation(&fixture.pool, owner("late"), attempt.connection_id, &late)
            .await?
            .is_none(),
        "an expired confirmation is refused"
    );
    Ok(())
}

#[tokio::test]
async fn external_oauth_connection_belongs_to_its_end_user() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let other = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let mine = connect(&fixture, id, "mine", "access-mine", Duration::hours(1)).await?;
    let theirs = connect(&fixture, id, "theirs", "access-theirs", Duration::hours(1)).await?;
    assert!(
        oauth::list_connections(&fixture.pool, fixture.id, "nobody", "actor")
            .await?
            .is_empty()
    );
    assert!(
        oauth::list_connections(&other.pool, other.id, "mine", "actor")
            .await?
            .is_empty()
    );
    assert!(matches!(
        oauth::connection_token(&other.pool, other.id, mine).await?,
        ConnectionToken::Unusable
    ));
    let session = fixture.session("mine").await?;
    assert!(matches!(
        submit(&fixture, session, "foreign", &[selection(id, theirs)]).await?,
        AcceptRunOutcome::McpServerRefused(SelectionRefusal::ConnectionNotFound)
    ));
    assert!(matches!(
        submit(&fixture, session, "own", &[selection(id, mine)]).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    // A sealed token copied onto another end user's row does not open there.
    query(
        "UPDATE mcp_oauth_connection SET sealed_access_token = (
             SELECT sealed_access_token FROM mcp_oauth_connection WHERE application_id = $1 AND id = $2)
          WHERE application_id = $1 AND id = $3",
    )
    .bind(fixture.id.0)
    .bind(theirs)
    .bind(mine)
    .execute(&fixture.pool)
    .await?;
    assert!(
        oauth::connection_token(&fixture.pool, fixture.id, mine)
            .await
            .is_err()
    );
    assert!(!oauth::disconnect(&fixture.pool, fixture.id, "mine", "actor", theirs).await?);
    assert!(oauth::disconnect(&fixture.pool, fixture.id, "theirs", "actor", theirs).await?);
    assert_eq!(
        status(&fixture, theirs).await?,
        ("disconnected".to_owned(), true)
    );
    assert!(token(&fixture, theirs).await?.is_none());
    assert!(!oauth::disconnect(&fixture.pool, fixture.id, "theirs", "actor", theirs).await?);
    let queued = oauth::due_revocations(&fixture.pool, Some(fixture.id), 10).await?;
    let [retired] = queued.as_slice() else {
        return Err(format!("expected one queued revocation, got {}", queued.len()).into());
    };
    assert_eq!(retired.connection_id, theirs);
    assert!(
        retired.is_refresh_token,
        "the refresh token is revoked first"
    );
    assert_eq!(retired.token.as_str(), "refresh-1");
    assert_eq!(retired.client.client_id, "router");
    assert!(
        oauth::due_revocations(&fixture.pool, Some(fixture.id), 10)
            .await?
            .is_empty(),
        "a claimed revocation waits before it is tried again"
    );
    assert!(!oauth::settle_revocation(&fixture.pool, retired, true).await?);
    let left: i64 =
        query_scalar("SELECT count(*) FROM mcp_oauth_revocation WHERE application_id = $1")
            .bind(fixture.id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(left, 0, "a revoked grant is forgotten");
    Ok(())
}

#[tokio::test]
async fn authorizing_again_forgets_the_connections_tool_choices() -> TestResult {
    use patina_store::gateway::{
        oauth::ConnectionOwner,
        tool_permissions::{self, Standing},
    };

    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let connection = connect(&fixture, id, "mine", "access-1", Duration::hours(1)).await?;
    let owner = ConnectionOwner {
        app: fixture.id,
        tenant: "mine",
        actor: "actor",
    };
    assert!(
        tool_permissions::set(
            &fixture.pool,
            owner,
            connection,
            "create_issue",
            Standing::Never
        )
        .await?
    );
    connect(&fixture, id, "mine", "access-2", Duration::hours(1)).await?;
    assert!(
        tool_permissions::list(&fixture.pool, owner, connection)
            .await?
            .is_empty()
    );
    let queued = oauth::due_revocations(&fixture.pool, Some(fixture.id), 10).await?;
    let [replaced] = queued.as_slice() else {
        return Err(format!("expected one queued revocation, got {}", queued.len()).into());
    };
    assert_eq!(
        replaced.token.as_str(),
        "refresh-1",
        "the replaced grant is revoked"
    );
    assert_eq!(
        token(&fixture, connection).await?.as_deref(),
        Some("access-2")
    );
    Ok(())
}

#[tokio::test]
async fn an_older_consent_does_not_replace_a_grant_completed_after_it_started() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let mut taken = Vec::new();
    for _ in 0..2 {
        let ticket = format!("ticket-{}", Uuid::now_v7());
        let state = format!("state-{}", Uuid::now_v7());
        assert!(matches!(
            oauth::start_connect(&fixture.pool, &request(&fixture, id, "mine", &ticket)).await?,
            ConnectOutcome::Started { .. }
        ));
        oauth::redeem_ticket(&fixture.pool, &ticket, &state)
            .await?
            .ok_or("the ticket was refused")?;
        taken.push(
            oauth::take_callback(&fixture.pool, &state)
                .await?
                .ok_or("the callback was refused")?,
        );
    }
    let newer = tokens("access-new", None, Duration::hours(1));
    assert!(oauth::complete_connect(&fixture.pool, &taken[1], &newer).await?);
    let older = tokens("access-old", None, Duration::hours(1));
    assert!(!oauth::complete_connect(&fixture.pool, &taken[0], &older).await?);
    assert_eq!(
        token(&fixture, taken[1].connection_id).await?.as_deref(),
        Some("access-new")
    );
    oauth::abandon_tokens(&fixture.pool, &taken[0], "access-old", None).await?;
    let queued = oauth::due_revocations(&fixture.pool, Some(fixture.id), 10).await?;
    let [abandoned] = queued.as_slice() else {
        return Err(format!("expected one queued revocation, got {}", queued.len()).into());
    };
    assert!(!abandoned.is_refresh_token);
    assert_eq!(abandoned.token.as_str(), "access-old");
    Ok(())
}

#[tokio::test]
async fn a_consent_attempt_is_deleted_a_day_after_it_expires() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let ticket = format!("ticket-{}", Uuid::now_v7());
    let ConnectOutcome::Started { connection_id, .. } =
        oauth::start_connect(&fixture.pool, &request(&fixture, id, "mine", &ticket)).await?
    else {
        return Err("the consent attempt did not start".into());
    };
    let expired = |age: &'static str| {
        query(
            "UPDATE mcp_oauth_state SET expires_at = clock_timestamp() - $3::interval
              WHERE application_id = $1 AND connection_id = $2",
        )
        .bind(fixture.id.0)
        .bind(connection_id)
        .bind(age)
        .execute(&fixture.pool)
    };
    expired("1 hour").await?;
    assert_eq!(
        oauth::delete_expired_attempts(&fixture.pool, Some(fixture.id), 10).await?,
        0,
        "a recently expired attempt is kept"
    );
    expired("2 days").await?;
    assert_eq!(
        oauth::delete_expired_attempts(&fixture.pool, Some(fixture.id), 10).await?,
        1
    );
    Ok(())
}

#[tokio::test]
async fn a_consent_replaced_while_its_code_is_exchanged_does_not_install_its_grant() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let id = oauth_server(&fixture).await?;
    let mut taken = Vec::new();
    let mut started = Vec::new();
    for _ in 0..2 {
        let ticket = format!("ticket-{}", Uuid::now_v7());
        let state = format!("state-{}", Uuid::now_v7());
        assert!(matches!(
            oauth::start_connect(&fixture.pool, &request(&fixture, id, "mine", &ticket)).await?,
            ConnectOutcome::Started { .. }
        ));
        started.push((ticket, state));
        let (ticket, state) = started.last().ok_or("no attempt")?;
        oauth::redeem_ticket(&fixture.pool, ticket, state)
            .await?
            .ok_or("the ticket was refused")?;
        taken.push(
            oauth::take_callback(&fixture.pool, state)
                .await?
                .ok_or("the callback was refused")?,
        );
    }
    let older = tokens("access-old", None, Duration::hours(1));
    assert!(
        !oauth::complete_connect(&fixture.pool, &taken[0], &older).await?,
        "an attempt the end user replaced cannot install its account, even first"
    );
    let newer = tokens("access-new", None, Duration::hours(1));
    assert!(oauth::complete_connect(&fixture.pool, &taken[1], &newer).await?);
    assert_eq!(
        token(&fixture, taken[1].connection_id).await?.as_deref(),
        Some("access-new")
    );
    Ok(())
}
