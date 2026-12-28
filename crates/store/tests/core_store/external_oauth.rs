// file-length-exemption: OAuth and write consent tests reuse connected accounts to check which end user owns each decision.
use chrono::{Duration, Utc};
use patina_contracts::v1::{McpAuthMode, McpServerSelection, McpToolSelection};
use patina_store::{
    gateway::{
        external::SelectionRefusal,
        oauth::{
            self, ConnectOutcome, ConnectRequest, ConnectionOwner, ConnectionToken, NewTokens,
            OAuthClient, OAuthRemoval, OAuthTarget, OAuthWrite, RefreshResult,
        },
    },
    runs::AcceptRunOutcome,
};
use patina_tools::mcp::oauth::TokenEndpointAuthMethod;
use sqlx::{query, query_scalar};
use uuid::Uuid;

use super::{
    Fixture, TestResult,
    external_mcp::{claim, server, submit},
};

const ISSUER: &str = "https://auth.example.com";
const RESOURCE: &str = "https://mcp.example.com/mcp";
const RETURN: &str = "https://app.example.com/connected";

async fn oauth_server(fixture: &Fixture) -> TestResult<Uuid> {
    let id = server(fixture, "tracker").await?;
    configure(fixture, id, ISSUER, "router").await?;
    oauth::add_return_uri(&fixture.pool, fixture.id, RETURN).await?;
    Ok(id)
}

async fn configure(fixture: &Fixture, id: Uuid, issuer: &str, client_id: &str) -> TestResult {
    let written = oauth::configure_server(
        &fixture.pool,
        fixture.id,
        id,
        &OAuthTarget {
            issuer,
            resource: RESOURCE,
            scopes: &["read".to_owned()],
            issuer_in_callback: true,
        },
        &OAuthClient::Preregistered {
            client_id,
            client_secret: Some("client-secret"),
            token_endpoint_auth_method: TokenEndpointAuthMethod::ClientSecretBasic,
        },
    )
    .await?;
    assert_eq!(written, OAuthWrite::Saved);
    Ok(())
}

fn request<'a>(
    fixture: &Fixture,
    server: Uuid,
    tenant: &'a str,
    ticket: &'a str,
) -> ConnectRequest<'a> {
    ConnectRequest {
        app: fixture.id,
        server,
        tenant,
        actor: "actor",
        return_uri: RETURN,
        client_state: Some("opaque"),
        ticket,
        pkce_verifier: "verifier-0123456789-0123456789-0123456789-01",
    }
}

fn tokens<'a>(access: &'a str, refresh: Option<&'a str>, expires_in: Duration) -> NewTokens<'a> {
    NewTokens {
        access_token: access,
        refresh_token: refresh,
        access_expires_at: Some(Utc::now() + expires_in),
        granted_scopes: &[],
    }
}

/// Runs the whole consent flow and returns the active connection.
async fn connect(
    fixture: &Fixture,
    server: Uuid,
    tenant: &str,
    access: &str,
    expires_in: Duration,
) -> TestResult<Uuid> {
    let ticket = format!("ticket-{}", Uuid::now_v7());
    let state = format!("state-{}", Uuid::now_v7());
    let ConnectOutcome::Started { connection_id, .. } =
        oauth::start_connect(&fixture.pool, &request(fixture, server, tenant, &ticket)).await?
    else {
        return Err("the consent attempt did not start".into());
    };
    oauth::redeem_ticket(&fixture.pool, &ticket, &state)
        .await?
        .ok_or("the ticket was refused")?;
    let attempt = oauth::take_callback(&fixture.pool, &state)
        .await?
        .ok_or("the callback was refused")?;
    let new = tokens(access, Some("refresh-1"), expires_in);
    assert!(oauth::complete_connect(&fixture.pool, &attempt, &new).await?);
    Ok(connection_id)
}

async fn token(fixture: &Fixture, connection: Uuid) -> TestResult<Option<String>> {
    Ok(
        match oauth::connection_token(&fixture.pool, fixture.id, connection).await? {
            ConnectionToken::Usable { token, .. } => Some(token.to_string()),
            ConnectionToken::NeedsRefresh(_) => Some("needs refresh".to_owned()),
            ConnectionToken::Refreshing => Some("refreshing".to_owned()),
            ConnectionToken::Unusable => None,
        },
    )
}

async fn status(fixture: &Fixture, connection: Uuid) -> TestResult<(String, bool)> {
    Ok(sqlx::query_as(
        "SELECT status, sealed_access_token IS NULL AND sealed_refresh_token IS NULL
           FROM mcp_oauth_connection WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(connection)
    .fetch_one(&fixture.pool)
    .await?)
}

fn selection(server_id: Uuid, connection: Uuid) -> McpServerSelection {
    McpServerSelection {
        server_id,
        auth_mode: McpAuthMode::OauthConnection,
        bearer: None,
        connection_id: Some(connection),
        tools: McpToolSelection::All,
        resources: Vec::new(),
        prompt: None,
    }
}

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

/// A claimed run of the end user `mine` with their active connection to a fresh OAuth server,
/// in an application and session that forward tool approvals.
pub(super) async fn park_write(
    fixture: &Fixture,
    run: patina_store::execution::RunFence,
    write: patina_store::gateway::external_writes::ExternalWrite<'_>,
) -> TestResult<patina_store::gateway::writes::PendingWrite> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let wait = patina_tools::InputWait::Write {
        catalog_arguments: None,
        server: Some((write.server_id, write.definition_sha256)),
        name: write.tool_name.into(),
        arguments: write.arguments_sha256,
        summary: "values hidden".into(),
    };
    assert_eq!(
        park_call(
            &fixture.pool,
            run,
            write.tool_call_id,
            "{}",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    let (input_id,operation_id)=sqlx::query_as("SELECT input_id,id FROM gateway_operation WHERE (application_id,run_id,tool_call_id)=($1,$2,$3)").bind(fixture.id.0).bind(run.run_id.0).bind(write.tool_call_id).fetch_one(&fixture.pool).await?;
    Ok(patina_store::gateway::writes::PendingWrite {
        input_id,
        operation_id,
    })
}

pub(super) async fn writing_run(
    fixture: &Fixture,
) -> TestResult<(patina_store::execution::RunFence, Uuid)> {
    writing_run_with_policy(fixture, true).await
}

pub(super) async fn writing_run_with_policy(
    fixture: &Fixture,
    writes: bool,
) -> TestResult<(patina_store::execution::RunFence, Uuid)> {
    external_run(fixture, writes, "forward").await
}

async fn external_run(
    fixture: &Fixture,
    writes: bool,
    approvals: &str,
) -> TestResult<(patina_store::execution::RunFence, Uuid)> {
    let id = oauth_server(fixture).await?;
    if writes {
        query("UPDATE mcp_server SET allow_writes=true WHERE application_id=$1 AND id=$2")
            .bind(fixture.id.0)
            .bind(id)
            .execute(&fixture.pool)
            .await?;
    }
    let mine = connect(fixture, id, "mine", "access-mine", Duration::hours(1)).await?;
    query("UPDATE application SET allow_approval_forwarding = true, gateway_owns_writes = true WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let policy = serde_json::json!({
        "version": 1, "tools": {"native": "none", "gateway": {"mode": "allowlist", "tools": []}},
        "approvals": approvals, "gatewayApprovalKind": "gateway_tool",
    });
    let patina_store::sessions::CreateSessionOutcome::Created(session) =
        patina_store::sessions::create_session(
            &fixture.pool,
            fixture.scope("mine"),
            &fixture.profile,
            1,
            Some(&policy),
        )
        .await?
    else {
        return Err("expected a session with a write policy".into());
    };
    assert!(matches!(
        submit(fixture, session.id, "writes", &[selection(id, mine)]).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let run = claim(fixture).await?;
    Ok((run, id))
}

#[tokio::test]
async fn gateway_write_policy_cannot_authorize_external_writes() -> TestResult {
    use patina_store::gateway::{
        external,
        external_writes::{self, ExternalWrite, Permission},
    };
    let fixture = Fixture::new(4, None).await?;
    let (run, id) = external_run(&fixture, true, "gateway").await?;
    let servers = external::live_servers(&fixture.pool, run, Some(id)).await?;
    assert_eq!(servers.len(), 1);
    assert!(!servers[0].writes);
    let write = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    assert!(matches!(
        external_writes::permission(&fixture.pool, run, write).await?,
        Permission::Refused
    ));
    Ok(())
}

#[tokio::test]
async fn an_external_write_is_approved_by_its_end_user_and_sent_once() -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    use patina_store::{
        gateway::{
            external,
            external_writes::{self, ExternalWrite, Permission},
            writes,
        },
        sessions::ActorScope,
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id) = writing_run(&fixture).await?;
    let write = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let live = |pool| external::live_servers(pool, run, Some(id));
    query("UPDATE mcp_server SET allow_writes=false WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    assert!(!live(&fixture.pool).await?.iter().any(|s| s.writes));
    assert!(
        matches!(
            external_writes::permission(&fixture.pool, run, write).await?,
            Permission::Refused
        ),
        "no write is asked for until the operator allows writes"
    );

    query("UPDATE mcp_server SET allow_writes = true WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    assert!(live(&fixture.pool).await?[0].writes);
    let pending = park_write(&fixture, run, write).await?;
    assert!(
        !external_writes::authorize(&fixture.pool, run, write, pending).await?,
        "nothing is sent before the end user approves"
    );
    let stranger = ActorScope {
        application_id: fixture.id,
        tenant_id: "theirs",
        actor_id: "actor",
    };
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            stranger,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::NotFound
    ));
    let owner = ActorScope {
        tenant_id: "mine",
        ..stranger
    };
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            owner,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    assert_replay_returns_the_receipt(&fixture.pool, owner, run.run_id, pending.input_id.unwrap())
        .await?;
    let run = claim(&fixture).await?;
    let changed = ExternalWrite {
        arguments_sha256: [3; 32],
        ..write
    };
    assert!(
        !external_writes::authorize(&fixture.pool, run, changed, pending).await?,
        "an approval covers only the arguments it was given for"
    );
    assert!(external_writes::authorize(&fixture.pool, run, write, pending).await?);
    assert!(
        !external_writes::authorize(&fixture.pool, run, write, pending).await?,
        "an approved write is sent once"
    );
    let in_flight: Option<Uuid> = sqlx::query_scalar(
        "SELECT gateway_write_in_flight FROM run WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(in_flight, Some(pending.operation_id));
    assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);

    Ok(())
}

#[tokio::test]
async fn an_operator_who_withdraws_writes_stops_an_approved_one() -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    use patina_store::{
        gateway::external_writes::{self, ExternalWrite},
        sessions::ActorScope,
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id) = writing_run(&fixture).await?;
    query("UPDATE mcp_server SET allow_writes = true WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    let owner = ActorScope {
        application_id: fixture.id,
        tenant_id: "mine",
        actor_id: "actor",
    };
    let next = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let pending = park_write(&fixture, run, next).await?;
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            owner,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    let run = claim(&fixture).await?;
    query("UPDATE mcp_server SET allow_writes = false WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    assert!(
        !external_writes::authorize(&fixture.pool, run, next, pending).await?,
        "an operator who withdraws writes stops an approved one before it is sent"
    );
    Ok(())
}

/// A writing run whose server allows writes, with the id of the end user's connection.
async fn writing_connection(
    fixture: &Fixture,
) -> TestResult<(patina_store::execution::RunFence, Uuid, Uuid)> {
    let (run, id) = writing_run(fixture).await?;
    query("UPDATE mcp_server SET allow_writes = true WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    let connection: Uuid = sqlx::query_scalar(
        "SELECT connection_id FROM run_mcp_server WHERE application_id = $1 AND run_id = $2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    Ok((run, id, connection))
}

#[tokio::test]
async fn an_always_allowed_tool_writes_without_asking_until_its_definition_changes() -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    use patina_store::{
        gateway::{
            external_writes::{self, ExternalWrite, Permission},
            writes,
        },
        sessions::ActorScope,
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id, _) = writing_connection(&fixture).await?;
    let write = |definition: u8| ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [definition; 32],
        arguments_sha256: [2; 32],
    };
    let owner = ActorScope {
        application_id: fixture.id,
        tenant_id: "mine",
        actor_id: "actor",
    };
    let first = write(1);
    let pending = park_write(&fixture, run, first).await?;
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            owner,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::ApproveAlways
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    let run = claim(&fixture).await?;
    assert!(external_writes::authorize(&fixture.pool, run, first, pending).await?);
    assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);

    let second = write(1);
    let Permission::Allowed(pending) =
        external_writes::permission(&fixture.pool, run, second).await?
    else {
        return Err("an always allowed tool does not ask again".into());
    };
    assert!(external_writes::authorize(&fixture.pool, run, second, pending).await?);
    assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);
    let asked: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM run_event WHERE application_id = $1 AND run_id = $2
           AND type = 'input.requested'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(asked, 1, "the end user was asked once");

    assert!(
        matches!(
            external_writes::permission(&fixture.pool, run, write(9)).await?,
            Permission::Ask
        ),
        "a changed tool definition asks again"
    );

    Ok(())
}

#[tokio::test]
async fn withdrawing_a_standing_permission_stops_a_write_that_was_not_sent() -> TestResult {
    use patina_store::gateway::{
        external_writes::{self, ExternalWrite, Permission},
        oauth::ConnectionOwner,
        tool_permissions::{self, Standing},
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id, connection) = writing_connection(&fixture).await?;
    let owner = ConnectionOwner {
        app: fixture.id,
        tenant: "mine",
        actor: "actor",
    };
    let write = || ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    for (withdrawn, name) in [
        (Standing::Default, "asking again"),
        (Standing::Never, "never"),
        (Standing::AlwaysAllow(&[9; 32]), "another definition"),
    ] {
        let allow = Standing::AlwaysAllow(&[1; 32]);
        assert!(
            tool_permissions::set(&fixture.pool, owner, connection, "create_issue", allow).await?
        );
        let write = write();
        let Permission::Allowed(pending) =
            external_writes::permission(&fixture.pool, run, write).await?
        else {
            return Err("a standing permission allows the write".into());
        };
        assert!(
            tool_permissions::set(&fixture.pool, owner, connection, "create_issue", withdrawn)
                .await?
        );
        assert!(
            !external_writes::authorize(&fixture.pool, run, write, pending).await?,
            "{name}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_never_allowed_tool_is_refused_and_a_removed_connection_forgets_its_choices() -> TestResult
{
    use patina_store::gateway::{
        external,
        external_writes::{self, ExternalWrite, Permission},
        oauth::ConnectionOwner,
        tool_permissions::{self, Standing},
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id, connection) = writing_connection(&fixture).await?;
    let write = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let connection_owner = ConnectionOwner {
        app: fixture.id,
        tenant: "mine",
        actor: "actor",
    };
    assert!(
        tool_permissions::set(
            &fixture.pool,
            connection_owner,
            connection,
            "create_issue",
            Standing::Never
        )
        .await?
    );
    assert!(matches!(
        external_writes::permission(&fixture.pool, run, write).await?,
        Permission::Refused
    ));
    assert!(
        external::live_servers(&fixture.pool, run, Some(id))
            .await?
            .is_empty()
    );
    let stranger = ConnectionOwner {
        tenant: "theirs",
        ..connection_owner
    };
    assert!(
        !tool_permissions::set(
            &fixture.pool,
            stranger,
            connection,
            "create_issue",
            Standing::Default
        )
        .await?,
        "only the connection's own end user changes its permissions"
    );
    assert!(oauth::disconnect(&fixture.pool, fixture.id, "mine", "actor", connection).await?);
    assert!(
        tool_permissions::list(&fixture.pool, connection_owner, connection)
            .await?
            .is_empty(),
        "a removed connection keeps no permissions"
    );
    Ok(())
}

#[tokio::test]
async fn a_grant_that_needs_reauthorizing_stops_calls_and_forgets_tool_choices() -> TestResult {
    use patina_store::gateway::{
        external,
        oauth::ConnectionOwner,
        tool_permissions::{self, Standing},
    };

    let fixture = Fixture::new(4, None).await?;
    let (run, id, connection) = writing_connection(&fixture).await?;
    let owner = ConnectionOwner {
        app: fixture.id,
        tenant: "mine",
        actor: "actor",
    };
    for (tool, standing) in [
        ("create_issue", Standing::AlwaysAllow(&[1; 32])),
        ("delete_repo", Standing::Never),
    ] {
        assert!(tool_permissions::set(&fixture.pool, owner, connection, tool, standing).await?);
    }
    assert!(
        external::live_servers(&fixture.pool, run, Some(id))
            .await?
            .is_empty()
    );
    query(
        "UPDATE mcp_oauth_connection SET status = 'reauthorization_required'
          WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(connection)
    .execute(&fixture.pool)
    .await?;
    assert!(
        !external::live_servers(&fixture.pool, run, Some(id)).await?[0].connected,
        "a call already connected with the old token is refused before it is sent"
    );
    assert!(
        tool_permissions::list(&fixture.pool, owner, connection)
            .await?
            .is_empty(),
        "the next grant may be for another upstream account"
    );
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

mod inputs {
    use patina_contracts::RunId;
    use patina_store::{
        execution::RunFence,
        run_inputs::{self, Decided},
        sessions::ActorScope,
    };
    use patina_tools::mcp::{Elicitation, ElicitationAnswer};
    use serde_json::{Value, json};
    use sqlx::query;
    use uuid::Uuid;

    use super::{Fixture, TestResult, writing_connection};

    fn requests() -> [(String, Elicitation); 2] {
        [
            (
                "ask".to_owned(),
                Elicitation::Form {
                    message: "Which repository?".into(),
                    schema: json!({"type": "object",
                        "properties": {"repo": {"type": "string"}}, "required": ["repo"]}),
                },
            ),
            (
                "page".to_owned(),
                Elicitation::Url {
                    message: "Confirm on the site".into(),
                    url: "https://mcp.example/confirm".into(),
                    elicitation_id: "e1".into(),
                },
            ),
        ]
    }

    fn owner(fixture: &Fixture) -> ActorScope<'_> {
        ActorScope {
            application_id: fixture.id,
            tenant_id: "mine",
            actor_id: "actor",
        }
    }

    fn accept(content: &Value) -> ElicitationAnswer {
        ElicitationAnswer::Accept {
            content: content.as_object().cloned(),
        }
    }

    async fn decide(
        fixture: &Fixture,
        scope: ActorScope<'_>,
        run: RunId,
        input: Uuid,
        answer: ElicitationAnswer,
    ) -> TestResult<Decided> {
        use patina_contracts::v1::AnswerRunInputRequest as Answer;
        let answer = match answer {
            ElicitationAnswer::Accept { content } => Answer::Accept { content },
            ElicitationAnswer::Decline => Answer::Decline,
            ElicitationAnswer::Cancel => Answer::Cancel,
        };
        Ok(run_inputs::answer(&fixture.pool, scope, run, input, &answer).await?)
    }

    async fn asked(fixture: &Fixture, count: usize) -> TestResult<(RunFence, Vec<Uuid>)> {
        let (run, server, _) = writing_connection(fixture).await?;
        if count == 1 {
            query("UPDATE run SET input_wait_ms=5 WHERE (application_id,id)=($1,$2)")
                .bind(fixture.id.0)
                .bind(run.run_id.0)
                .execute(&fixture.pool)
                .await?;
        }
        let requests = requests();
        let wait = patina_tools::InputWait::Elicitation {
            server,
            grant: None,
            definition: [1; 32],
            round: 1,
            asked: patina_tools::mcp::InputRequired {
                state: None,
                requests: requests[..count].to_vec(),
            },
            operation: None,
        };
        assert_eq!(
            patina_store::mcp_tasks::park_call(
                &fixture.pool,
                run,
                Uuid::now_v7(),
                "{}",
                patina_store::mcp_tasks::Destination::Input(&wait)
            )
            .await?,
            patina_store::mcp_tasks::Parked::Parked
        );
        let ids = sqlx::query_scalar(
            "SELECT id FROM run_input WHERE (application_id,run_id)=($1,$2) ORDER BY request_key",
        )
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .fetch_all(&fixture.pool)
        .await?;
        Ok((run, ids))
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "the scenario follows successive supervisor claims over one input round"
    )]
    async fn a_parked_task_asks_its_end_user_once_per_request_and_returns_the_answers_once()
    -> TestResult {
        use patina_store::mcp_tasks::{self, Asking, Park, Parked, TaskAnswers};
        use std::time::Duration;

        let fixture = Fixture::new(4, None).await?;
        let (run, server, _) = writing_connection(&fixture).await?;
        let parked = mcp_tasks::park(
            &fixture.pool,
            run,
            Park {
                tool_call_id: Uuid::now_v7(),
                server_id: server,
                server_url: "https://mcp.example/mcp",
                operation_id: None,
                grant_generation: None,
                task_id: "t-1",
                expires_at: None,
                poll_after: Duration::ZERO,
                checkpoint: "{}",
            },
        )
        .await?;
        assert_eq!(parked, Parked::Parked);
        let claim = |owner: &'static str| {
            let pool = fixture.pool.clone();
            let app = fixture.id;
            async move {
                sqlx::query(
                    "UPDATE run_mcp_task SET claim_until = clock_timestamp()
                     WHERE (application_id, run_id) = ($1, $2) AND claim_owner IS NOT NULL",
                )
                .bind(app.0)
                .bind(run.run_id.0)
                .execute(&pool)
                .await?;
                let mut claims =
                    mcp_tasks::claim_due(&pool, Some(app), owner, 8, Duration::from_secs(60))
                        .await?;
                TestResult::Ok(claims.pop().ok_or("expected a due task")?)
            }
        };
        let requests = requests();
        let first = claim("a").await?;
        assert_eq!(
            mcp_tasks::ask(&fixture.pool, &first, "a", &requests[..1], None).await?,
            Asking::Parked
        );
        let input: Uuid = sqlx::query_scalar(
            "SELECT id FROM run_input WHERE (application_id, run_id) = ($1, $2)",
        )
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .fetch_one(&fixture.pool)
        .await?;
        let run_id = RunId(run.run_id.0);
        let suspended: bool = sqlx::query_scalar(
            "SELECT claim_owner IS NULL AND next_poll_at = 'infinity' FROM run_mcp_task
             WHERE (application_id, run_id) = ($1, $2)",
        )
        .bind(fixture.id.0)
        .bind(run_id.0)
        .fetch_one(&fixture.pool)
        .await?;
        assert!(suspended);
        assert!(
            patina_store::mcp_tasks::claim_due(
                &fixture.pool,
                Some(fixture.id),
                "b",
                8,
                Duration::from_secs(60)
            )
            .await?
            .is_empty()
        );
        assert!(
            run_inputs::detail(&fixture.pool, owner(&fixture), run_id, input)
                .await?
                .is_some()
        );
        assert!(matches!(
            decide(
                &fixture,
                owner(&fixture),
                run_id,
                input,
                accept(&json!({"repo": "router"}))
            )
            .await?,
            Decided::Recorded(_)
        ));
        let third = claim("c").await?;
        let TaskAnswers::Answered(answers) = mcp_tasks::answers(&fixture.pool, &third, "c").await?
        else {
            return Err("the answers should be returned once".into());
        };
        assert_eq!(
            answers,
            [("ask".to_owned(), accept(&json!({"repo": "router"})))]
        );
        assert!(matches!(
            mcp_tasks::answers(&fixture.pool, &third, "c").await?,
            TaskAnswers::NoOpenRound
        ));
        let fourth = claim("d").await?;
        assert!(!fourth.asking);
        assert_eq!(
            mcp_tasks::ask(&fixture.pool, &fourth, "d", &requests[..1], None).await?,
            Asking::AlreadyAnswered
        );
        let opened: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM run_input WHERE (application_id, run_id) = ($1, $2)",
        )
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!(opened, 1);
        Ok(())
    }

    #[tokio::test]
    async fn an_mcp_input_is_answered_only_by_its_end_user_and_only_once() -> TestResult {
        let fixture = Fixture::new(4, None).await?;
        let (run, ids) = asked(&fixture, 2).await?;
        let run_id = RunId(run.run_id.0);
        let owner = owner(&fixture);
        let stranger = ActorScope {
            tenant_id: "theirs",
            ..owner
        };
        assert!(
            run_inputs::detail(&fixture.pool, stranger, run_id, ids[0])
                .await?
                .is_none()
        );
        let detail = run_inputs::detail(&fixture.pool, owner, run_id, ids[0])
            .await?
            .ok_or("the end user reads their input")?;
        assert!(matches!(
            detail.request,
            patina_contracts::v1::InputRequest::McpElicitation {
                request: patina_contracts::v1::ServerQuestion::Form { .. },
                ..
            }
        ));
        assert!(matches!(
            decide(
                &fixture,
                stranger,
                run_id,
                ids[0],
                accept(&json!({"repo": "x"}))
            )
            .await?,
            Decided::NotFound
        ));
        assert!(matches!(
            decide(&fixture, owner, run_id, ids[0], accept(&json!({"repo": 7}))).await?,
            Decided::Invalid
        ));
        assert!(matches!(
            decide(
                &fixture,
                owner,
                run_id,
                ids[0],
                accept(&json!({"repo": "router"}))
            )
            .await?,
            Decided::Recorded(_)
        ));
        assert!(matches!(
            decide(&fixture, owner, run_id, ids[0], ElicitationAnswer::Decline).await?,
            Decided::Closed
        ));
        assert!(
            matches!(
                decide(&fixture, owner, run_id, ids[1], accept(&json!({}))).await?,
                Decided::Invalid
            ),
            "a page takes no content"
        );
        assert_eq!(
            patina_store::runs::find_run(&fixture.pool, owner, run_id)
                .await?
                .unwrap()
                .pending_inputs
                .len(),
            1
        );
        Ok(())
    }
    #[tokio::test]
    async fn deleting_a_server_closes_inline_inputs_and_retains_the_sealed_url() -> TestResult {
        let fixture = Fixture::new(4, None).await?;
        let (run, ids) = asked(&fixture, 2).await?;
        let server = sqlx::query_scalar(
            "SELECT server_id FROM run_input WHERE (application_id, run_id, id) = ($1, $2, $3)",
        )
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .bind(ids[1])
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!(
            patina_store::gateway::external::delete_server(&fixture.pool, fixture.id, server)
                .await?,
            patina_store::gateway::external::ServerDeletion::Deleted
        );
        for id in &ids {
            let detail = run_inputs::detail(&fixture.pool, owner(&fixture), run.run_id, *id)
                .await?
                .unwrap();
            assert_eq!(detail.state, patina_contracts::v1::InputState::Closed);
            if *id == ids[1] {
                assert_eq!(
                    serde_json::to_value(detail.request)?["request"]["elicitationId"],
                    "e1"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn answers_reach_the_run_once_and_remain_sealed() -> TestResult {
        let fixture = Fixture::new(4, None).await?;
        let (run, ids) = asked(&fixture, 2).await?;
        let run_id = run.run_id;
        let scope = owner(&fixture);
        let form = accept(&json!({"repo":"router"}));
        let page = ElicitationAnswer::Accept { content: None };
        for (id, answer) in [(ids[0], form.clone()), (ids[1], page.clone())] {
            assert!(matches!(
                decide(&fixture, scope, run_id, id, answer).await?,
                Decided::Recorded(_)
            ));
        }
        // A URL answer retried with explicit null must match the omitted form.
        let retry = serde_json::from_value(json!({"action":"accept","content":null}))?;
        assert!(matches!(
            run_inputs::answer(&fixture.pool, scope, run_id, ids[1], &retry).await?,
            Decided::Recorded(_)
        ));
        let resumed = super::claim(&fixture).await?;
        let response = patina_store::mcp_tasks::take_resume(&fixture.pool, resumed)
            .await?
            .unwrap();
        let patina_tools::InputResult::Elicitation { answers, .. } =
            serde_json::from_str(&response.outcome)?
        else {
            return Err("wrong continuation".into());
        };
        assert_eq!(answers["ask"], form);
        assert_eq!(answers["page"], page);
        assert!(
            patina_store::mcp_tasks::take_resume(&fixture.pool, resumed)
                .await?
                .is_none()
        );
        let sealed: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM run_input WHERE application_id = $1 AND run_id = $2
               AND (sealed_request IS NOT NULL AND sealed_answer IS NOT NULL)",
        )
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!(sealed, 2);
        Ok(())
    }

    #[tokio::test]
    async fn revoked_forwarding_cancels_the_round_without_disclosing_an_earlier_answer()
    -> TestResult {
        let fixture = Fixture::new(4, None).await?;
        let (run, ids) = asked(&fixture, 2).await?;
        assert!(matches!(
            decide(
                &fixture,
                owner(&fixture),
                run.run_id,
                ids[0],
                accept(&json!({"repo":"router"}))
            )
            .await?,
            Decided::Recorded(_)
        ));
        query("UPDATE session SET execution_policy=execution_policy-'approvals'-'gatewayApprovalKind' WHERE application_id=$1 AND id=(SELECT session_id FROM run WHERE application_id=$1 AND id=$2)").bind(fixture.id.0).bind(run.run_id.0).execute(&fixture.pool).await?;
        assert!(matches!(
            decide(
                &fixture,
                owner(&fixture),
                run.run_id,
                ids[1],
                ElicitationAnswer::Decline
            )
            .await?,
            Decided::Closed
        ));
        query("UPDATE application SET allow_approval_forwarding=false WHERE id=$1")
            .bind(fixture.id.0)
            .execute(&fixture.pool)
            .await?;
        assert!(crate::run_messages::try_claim(&fixture).await?.is_none());
        query("UPDATE application SET allow_approval_forwarding=true WHERE id=$1")
            .bind(fixture.id.0)
            .execute(&fixture.pool)
            .await?;
        let resumed = super::claim(&fixture).await?;
        let response = patina_store::mcp_tasks::take_resume(&fixture.pool, resumed)
            .await?
            .unwrap();
        let patina_tools::InputResult::Elicitation { answers, .. } =
            serde_json::from_str(&response.outcome)?
        else {
            return Err("wrong continuation".into());
        };
        assert_eq!(answers["ask"], ElicitationAnswer::Cancel);
        assert_eq!(answers["page"], ElicitationAnswer::Cancel);
        Ok(())
    }

    #[tokio::test]
    async fn an_expired_input_reaches_the_server_as_a_cancel() -> TestResult {
        let fixture = Fixture::new(4, None).await?;
        let (run, ids) = asked(&fixture, 1).await?;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let (sweep, answer) = tokio::join!(
            run_inputs::expire(&fixture.pool, Some(fixture.id)),
            decide(
                &fixture,
                owner(&fixture),
                run.run_id,
                ids[0],
                ElicitationAnswer::Decline
            )
        );
        sweep?;
        assert!(matches!(answer?, Decided::Closed));
        let resumed = super::claim(&fixture).await?;
        let response = patina_store::mcp_tasks::take_resume(&fixture.pool, resumed)
            .await?
            .unwrap();
        let patina_tools::InputResult::Elicitation { answers, .. } =
            serde_json::from_str(&response.outcome)?
        else {
            return Err("wrong continuation".into());
        };
        assert_eq!(answers["ask"], ElicitationAnswer::Cancel);
        let resolved: Vec<Value> = sqlx::query_scalar(
            "SELECT payload FROM run_event WHERE application_id = $1 AND run_id = $2
               AND type = 'input.resolved'",
        )
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .fetch_all(&fixture.pool)
        .await?;
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0]["resolution"], "expired");
        Ok(())
    }
}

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

#[tokio::test]
async fn an_approval_asked_before_authorizing_again_cannot_be_decided() -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    use patina_store::{gateway::external_writes::ExternalWrite, sessions::ActorScope};

    let fixture = Fixture::new(4, None).await?;
    let (run, id) = writing_run(&fixture).await?;
    query("UPDATE mcp_server SET allow_writes = true WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    let write = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let pending = park_write(&fixture, run, write).await?;
    connect(
        &fixture,
        id,
        "mine",
        "access-other-account",
        Duration::hours(1),
    )
    .await?;
    let owner = ActorScope {
        application_id: fixture.id,
        tenant_id: "mine",
        actor_id: "actor",
    };
    let decided = patina_store::run_inputs::answer(
        &fixture.pool,
        owner,
        run.run_id,
        pending.input_id.unwrap(),
        &AnswerRunInputRequest::ApproveAlways,
    )
    .await?;
    assert!(
        matches!(decided, patina_store::run_inputs::Decided::Closed),
        "the approval was asked for the grant the end user replaced"
    );
    let standing: i64 = query_scalar(
        "SELECT count(*) FROM mcp_tool_permission WHERE application_id = $1 AND permission = 'always_allow'",
    )
    .bind(fixture.id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        standing, 0,
        "no standing permission carries to the new grant"
    );
    Ok(())
}

async fn assert_replay_returns_the_receipt(
    pool: &sqlx::PgPool,
    owner: patina_store::sessions::ActorScope<'_>,
    run: patina_contracts::RunId,
    approval: uuid::Uuid,
) -> TestResult {
    use patina_contracts::v1::AnswerRunInputRequest;
    assert!(matches!(
        patina_store::run_inputs::answer(
            pool,
            owner,
            run,
            approval,
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    for different in [
        &AnswerRunInputRequest::Decline,
        &AnswerRunInputRequest::ApproveAlways,
    ] {
        assert!(matches!(
            patina_store::run_inputs::answer(pool, owner, run, approval, different).await?,
            patina_store::run_inputs::Decided::Closed
        ));
    }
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
