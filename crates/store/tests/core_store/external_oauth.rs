mod clients;
mod configuration;
mod consent;
mod inputs;
mod refresh;
mod writes;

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
