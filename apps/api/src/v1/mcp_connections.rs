use axum::{
    Json,
    extract::{Path, Request, State},
    http::{StatusCode, Uri},
};
use chrono::Utc;
use patina_contracts::v1::{
    ConfirmMcpConnectionRequest, ConnectMcpServerRequest, ErrorCode, McpConnection,
    McpConnectionList, McpConnectionStarted, McpConnectionStatus, McpConnectionTool,
    McpConnectionToolList, McpPrompt, McpPromptArgument, McpPromptList, McpToolPermission,
    SetMcpToolPermissionRequest,
};
use patina_store::gateway::catalog::Ceiling;
use patina_store::gateway::credential::{self, CredentialError};
use patina_store::gateway::external::LiveCredential;
use patina_store::gateway::oauth::{
    self, CallbackAttempt, ConnectOutcome, ConnectRequest, Connection, ConnectionOwner, NewTokens,
};
use patina_store::gateway::tool_permissions::{self, Standing, StoredPermission};
use patina_tools::mcp::oauth::{
    self as client, Issuer, OAuthError, OAuthHttp, Pkce, ResourceUri, TokenSet,
};
use patina_tools::mcp::{DISCOVERY_BYTES, DiscoveredTool, Endpoint, GatewayError, Session};
use sqlx::PgPool;
use url::Url;
use uuid::Uuid;

use crate::{
    NoStore,
    error::ApiError,
    extract::{ResourceId, Scope, decode},
    mcp_connections::{public_urls, query_param, random_secret},
    no_store,
    resources::timestamp,
};

#[cfg(feature = "openapi")]
pub(crate) mod openapi;

fn not_configured() -> ApiError {
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Unavailable,
        "MCP account connections are not configured.",
    )
}

pub(crate) async fn connect(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(server): ResourceId,
    mut request: Request,
) -> Result<(StatusCode, NoStore<Json<McpConnectionStarted>>), ApiError> {
    let body: ConnectMcpServerRequest = decode(&mut request)?;
    body.validate()?;
    let urls = public_urls().ok_or_else(not_configured)?;
    let ticket = random_secret().ok_or_else(ApiError::internal)?;
    let pkce = Pkce::generate().map_err(|_| ApiError::internal())?;
    let owner = scope.as_store_scope();
    let outcome = oauth::start_connect(
        &pool,
        &ConnectRequest {
            app: owner.application_id,
            server,
            tenant: owner.tenant_id,
            actor: owner.actor_id,
            return_uri: &body.return_uri,
            client_state: body.client_state.as_deref(),
            ticket: &ticket,
            pkce_verifier: pkce.verifier(),
        },
    )
    .await?;
    match outcome {
        ConnectOutcome::Started {
            connection_id,
            expires_at,
        } => {
            let mut authorize_url = urls.authorize;
            authorize_url
                .query_pairs_mut()
                .append_pair("ticket", &ticket);
            tracing::info!(
                application_id = %owner.application_id.0,
                server_id = %server,
                connection_id = %connection_id,
                "started an MCP account connection"
            );
            Ok((
                StatusCode::CREATED,
                no_store(Json(McpConnectionStarted {
                    connection_id,
                    authorize_url: authorize_url.into(),
                    expires_at: timestamp(expires_at),
                })),
            ))
        }
        ConnectOutcome::ServerNotFound => Err(ApiError::not_found("The MCP server was not found.")),
        ConnectOutcome::NotAvailable => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The MCP server does not accept account connections.",
        )),
        ConnectOutcome::ReturnUriNotAllowed => Err(ApiError::validation("returnUri")),
        ConnectOutcome::NoKey => Err(not_configured()),
    }
}

pub(crate) async fn list(
    State(pool): State<PgPool>,
    scope: Scope,
) -> Result<NoStore<Json<McpConnectionList>>, ApiError> {
    let owner = scope.as_store_scope();
    let connections =
        oauth::list_connections(&pool, owner.application_id, owner.tenant_id, owner.actor_id)
            .await?
            .into_iter()
            .filter_map(wire_connection)
            .collect();
    Ok(no_store(Json(McpConnectionList { connections })))
}

fn wire_connection(connection: Connection) -> Option<McpConnection> {
    let status = match connection.status.as_str() {
        "pending" => McpConnectionStatus::Pending,
        "active" => McpConnectionStatus::Active,
        "reauthorization_required" => McpConnectionStatus::ReauthorizationRequired,
        _ => return None,
    };
    Some(McpConnection {
        id: connection.id,
        server_id: connection.server_id,
        status,
        granted_scopes: connection.granted_scopes,
        created_at: timestamp(connection.created_at),
        updated_at: timestamp(connection.updated_at),
    })
}

/// The prompts an external MCP server offers, read with the end user's connection, so the
/// application can show them like slash commands and pass the chosen one to a run.
pub(crate) async fn prompts(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(server): ResourceId,
    uri: Uri,
) -> Result<NoStore<Json<McpPromptList>>, ApiError> {
    let connection = query_param(uri.query(), "connectionId")
        .and_then(|value| value.parse::<Uuid>().ok())
        .ok_or_else(|| ApiError::validation("connectionId"))?;
    let store_scope = scope.as_store_scope();
    let owner = ConnectionOwner {
        app: store_scope.application_id,
        tenant: store_scope.tenant_id,
        actor: store_scope.actor_id,
    };
    let url = oauth::connected_server_url(&pool, owner, server, connection)
        .await?
        .ok_or_else(|| ApiError::not_found("The active MCP connection was not found."))?;
    let listed = read_with_connection(&pool, owner, connection, &url, async |session| {
        session.list_prompts().await
    })
    .await?;
    let prompts = listed
        .into_iter()
        .map(|prompt| McpPrompt {
            name: prompt.name,
            title: prompt.title,
            description: prompt.description,
            arguments: prompt
                .arguments
                .into_iter()
                .map(|argument| McpPromptArgument {
                    name: argument.name,
                    description: argument.description,
                    required: argument.required,
                })
                .collect(),
        })
        .collect();
    Ok(no_store(Json(McpPromptList { prompts })))
}

const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// Opens a session on the server with the end user's connection, reads what `read` asks
/// for, and closes it, all within `READ_TIMEOUT`.
async fn read_with_connection<T>(
    pool: &PgPool,
    owner: ConnectionOwner<'_>,
    connection: Uuid,
    url: &str,
    read: impl AsyncFnOnce(&mut Session) -> Result<T, GatewayError>,
) -> Result<T, ApiError> {
    let credential = credential::resolve(pool, owner.app, &LiveCredential::Connection(connection))
        .await
        .map_err(|error| match error {
            CredentialError::Reauthorize => ApiError::new(
                StatusCode::CONFLICT,
                ErrorCode::Conflict,
                "An MCP connection needs the end user to authorize it again.",
            ),
            CredentialError::Unavailable => server_unavailable(),
        })?;
    tokio::time::timeout(READ_TIMEOUT, async {
        let mut session = Session::connect_with_auth(
            Endpoint::External,
            url,
            credential.as_session_auth(),
            DISCOVERY_BYTES,
        )
        .await?;
        session.initialize().await?;
        let read = read(&mut session).await;
        session.close().await?;
        read
    })
    .await
    .map_err(|_| server_unavailable())?
    .map_err(|_| server_unavailable())
}

fn owner(scope: &Scope) -> ConnectionOwner<'_> {
    let scope = scope.as_store_scope();
    ConnectionOwner {
        app: scope.application_id,
        tenant: scope.tenant_id,
        actor: scope.actor_id,
    }
}

/// The tools a run could reach through the connection: read-only ones and, when the
/// operator allows writes, the others, all within the operator's ceiling.
async fn connection_tools(
    pool: &PgPool,
    owner: ConnectionOwner<'_>,
    connection: Uuid,
) -> Result<Vec<(String, DiscoveredTool)>, ApiError> {
    let server = tool_permissions::connected_server(pool, owner, connection)
        .await?
        .ok_or_else(|| ApiError::not_found("The active MCP connection was not found."))?;
    let listed = read_with_connection(pool, owner, connection, &server.url, async |session| {
        session.discover(&server.name).await
    })
    .await?;
    let mut tools = Vec::with_capacity(listed.len());
    for (name, definition) in listed {
        let definition: DiscoveredTool =
            serde_json::from_value(definition).map_err(|_| server_unavailable())?;
        let within = match &server.tool_ceiling {
            Ceiling::All => true,
            Ceiling::Allowlist { tools } => tools.contains(&name),
        };
        if within && (definition.read_only || server.allow_writes) {
            tools.push((name, definition));
        }
    }
    Ok(tools)
}

fn standing_of(
    definition: &DiscoveredTool,
    stored: Option<&StoredPermission>,
) -> McpToolPermission {
    match stored.map(|stored| {
        (
            stored.permission.as_str(),
            stored.definition_sha256.as_deref(),
        )
    }) {
        Some(("never", _)) => McpToolPermission::Never,
        Some(("always_allow", Some(sha256))) if sha256 == definition.sha256() => {
            McpToolPermission::AlwaysAllow
        }
        _ if definition.read_only => McpToolPermission::AlwaysAllow,
        _ => McpToolPermission::Ask,
    }
}

fn connection_tool(
    name: String,
    definition: &DiscoveredTool,
    permission: McpToolPermission,
) -> McpConnectionTool {
    McpConnectionTool {
        name,
        description: definition.description.clone(),
        read_only: definition.read_only,
        permission,
    }
}

pub(crate) async fn tools(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(connection): ResourceId,
) -> Result<NoStore<Json<McpConnectionToolList>>, ApiError> {
    let owner = owner(&scope);
    let listed = connection_tools(&pool, owner, connection).await?;
    let stored = tool_permissions::list(&pool, owner, connection).await?;
    let tools = listed
        .into_iter()
        .map(|(name, definition)| {
            let permission = standing_of(
                &definition,
                stored.iter().find(|stored| stored.tool_name == name),
            );
            connection_tool(name, &definition, permission)
        })
        .collect();
    Ok(no_store(Json(McpConnectionToolList { tools })))
}

pub(crate) async fn set_tool_permission(
    State(pool): State<PgPool>,
    scope: Scope,
    Path((connection, name)): Path<(String, String)>,
    mut request: Request,
) -> Result<NoStore<Json<McpConnectionTool>>, ApiError> {
    let ResourceId(connection) = ResourceId::parse(&connection)?;
    if name.is_empty() || name.len() > 512 || name.chars().any(char::is_control) {
        return Err(ApiError::validation("toolName"));
    }
    let body: SetMcpToolPermissionRequest = decode(&mut request)?;
    let owner = owner(&scope);
    let (name, definition) = connection_tools(&pool, owner, connection)
        .await?
        .into_iter()
        .find(|(listed, _)| *listed == name)
        .ok_or_else(|| ApiError::not_found("The MCP tool was not found."))?;
    let sha256 = definition.sha256();
    let standing = match (body.permission, definition.read_only) {
        (McpToolPermission::Ask, true) => return Err(ApiError::validation("permission")),
        (McpToolPermission::AlwaysAllow, true) | (McpToolPermission::Ask, false) => {
            Standing::Default
        }
        (McpToolPermission::AlwaysAllow, false) => Standing::AlwaysAllow(&sha256),
        (McpToolPermission::Never, _) => Standing::Never,
    };
    if !tool_permissions::set(&pool, owner, connection, &name, standing).await? {
        return Err(ApiError::not_found(
            "The active MCP connection was not found.",
        ));
    }
    Ok(no_store(Json(connection_tool(
        name,
        &definition,
        body.permission,
    ))))
}

fn server_unavailable() -> ApiError {
    ApiError::new(
        StatusCode::BAD_GATEWAY,
        ErrorCode::Unavailable,
        "The external MCP server is unavailable.",
    )
}

/// Activates a connection its end user authorized. The application calls this from its own
/// session for that end user, so a consent link forwarded to someone else activates nothing.
pub(crate) async fn confirm(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(connection): ResourceId,
    mut request: Request,
) -> Result<NoStore<Json<McpConnection>>, ApiError> {
    let body: ConfirmMcpConnectionRequest = decode(&mut request)?;
    body.validate()?;
    let urls = public_urls().ok_or_else(not_configured)?;
    let store_scope = scope.as_store_scope();
    let owner = ConnectionOwner {
        app: store_scope.application_id,
        tenant: store_scope.tenant_id,
        actor: store_scope.actor_id,
    };
    let (attempt, code) = oauth::take_confirmation(&pool, owner, connection, &body.confirmation)
        .await?
        .ok_or_else(|| {
            ApiError::not_found("The MCP connection confirmation was not found or has expired.")
        })?;
    let issuer = Issuer::parse(&attempt.issuer).map_err(|_| ApiError::internal())?;
    let callback = urls.callback_for(&issuer, attempt.issuer_in_callback);
    let tokens = exchange(&attempt, &code, &callback)
        .await
        .map_err(|error| {
            tracing::warn!(connection_id = %connection, %error, "an MCP authorization could not be exchanged");
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                ErrorCode::Unavailable,
                "The authorization server did not issue a token for this connection.",
            )
        })?;
    if !store_tokens(&pool, &attempt, &tokens).await? {
        oauth::abandon_tokens(
            &pool,
            &attempt,
            &tokens.access_token,
            tokens.refresh_token.as_deref().map(String::as_str),
        )
        .await?;
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The MCP connection changed while it was being authorized; start again.",
        ));
    }
    oauth::list_connections(&pool, owner.app, owner.tenant, owner.actor)
        .await?
        .into_iter()
        .find(|listed| listed.id == connection)
        .and_then(wire_connection)
        .map(|connected| no_store(Json(connected)))
        .ok_or_else(ApiError::internal)
}

pub(crate) async fn disconnect(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(connection): ResourceId,
) -> Result<StatusCode, ApiError> {
    let owner = scope.as_store_scope();
    if !oauth::disconnect(
        &pool,
        owner.application_id,
        owner.tenant_id,
        owner.actor_id,
        connection,
    )
    .await?
    {
        return Err(ApiError::not_found("The MCP connection was not found."));
    }
    tracing::info!(
        application_id = %owner.application_id.0,
        connection_id = %connection,
        "disconnected an MCP account connection"
    );
    Ok(StatusCode::NO_CONTENT)
}

async fn exchange(
    attempt: &CallbackAttempt,
    code: &str,
    callback: &Url,
) -> Result<TokenSet, OAuthError> {
    let issuer = Issuer::parse(&attempt.issuer)?;
    let http = OAuthHttp::default();
    let server = client::discover_authorization_server(&http, &issuer).await?;
    let identity = client::stored_identity(
        &attempt.client.kind,
        &attempt.client.client_id,
        attempt.client.client_secret.clone(),
        attempt.client.token_endpoint_auth_method,
        &server,
    )?;
    let resource = ResourceUri::parse(&attempt.resource)?;
    client::exchange_code(
        &http,
        &server,
        &identity,
        code,
        &attempt.pkce_verifier,
        callback,
        &resource,
    )
    .await
}

async fn store_tokens(
    pool: &PgPool,
    attempt: &CallbackAttempt,
    tokens: &TokenSet,
) -> Result<bool, ApiError> {
    let access_expires_at = tokens
        .expires_in
        .and_then(|lifetime| chrono::TimeDelta::from_std(lifetime).ok())
        .and_then(|lifetime| Utc::now().checked_add_signed(lifetime));
    let granted_scopes: Vec<String> = tokens.scope.as_deref().map_or_else(
        || attempt.scopes.clone(),
        |scope| scope.split_ascii_whitespace().map(str::to_owned).collect(),
    );
    let stored = oauth::complete_connect(
        pool,
        attempt,
        &NewTokens {
            access_token: &tokens.access_token,
            refresh_token: tokens.refresh_token.as_deref().map(String::as_str),
            access_expires_at,
            granted_scopes: &granted_scopes,
        },
    )
    .await?;
    if stored {
        tracing::info!(
            application_id = %attempt.app.0,
            connection_id = %attempt.connection_id,
            "connected an MCP account"
        );
    }
    Ok(stored)
}
