//! End users connect their own account on an external MCP server once, and runs then
//! select that connection. `/v1` starts and manages connections; `/oauth/mcp` is the
//! browser leg between the authorization server and the application's return address.

use axum::{
    Json,
    extract::{Path, Request, State},
    http::{
        HeaderMap, HeaderValue, StatusCode, Uri,
        header::{
            CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, COOKIE, LOCATION,
            REFERRER_POLICY, SET_COOKIE, X_CONTENT_TYPE_OPTIONS,
        },
    },
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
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
    self as client, CallbackVerification, Issuer, OAuthError, OAuthHttp, Pkce, ProviderErrorCode,
    ResourceUri, TokenEndpointAuthMethod, TokenSet,
};
use patina_tools::mcp::{DISCOVERY_BYTES, DiscoveredTool, Endpoint, GatewayError, Session};
use rand::{TryRng, rngs::SysRng};
use sqlx::PgPool;
use subtle::ConstantTimeEq;
use url::{Url, form_urlencoded};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    NoStore,
    error::ApiError,
    extract::{ResourceId, Scope, decode},
    no_store,
    resources::timestamp,
};

#[cfg(feature = "openapi")]
pub(super) mod openapi;

pub(crate) const AUTHORIZE_PATH: &str = "/oauth/mcp/authorize";
pub(crate) const CALLBACK_PATH: &str = "/oauth/mcp/callback";
pub(crate) const CALLBACK_ISSUER_PATH: &str = "/oauth/mcp/callback/{issuer_key}";
pub(crate) const CLIENT_PATH: &str = "/oauth/mcp/client.json";
const STATE_COOKIE: &str = "__Host-patina-mcp-oauth";
pub(crate) const CLIENT_NAME: &str = "Patina";

const EXPIRED: &str =
    "This sign-in link has expired or was already used. Start again from the application.";
const UNAVAILABLE: &str = "Connecting accounts is not available right now.";
const PROVIDER: &str =
    "The service you are connecting could not be reached. Start again from the application.";

/// Router's own public addresses, from `ROUTER_PUBLIC_URL` (an `https` origin).
pub(crate) struct PublicUrls {
    authorize: Url,
    pub(crate) callback: Url,
    pub(crate) client: Url,
}

impl PublicUrls {
    /// Returns the legacy callback URI for RFC 9207 issuers, or a distinct per-issuer
    /// callback URI (RFC 9700 section 4.4.2) for issuers that do not advertise `iss`.
    pub(crate) fn callback_for(&self, issuer: &Issuer, issuer_in_callback: bool) -> Url {
        if issuer_in_callback {
            return self.callback.clone();
        }
        let mut url = self.callback.clone();
        url.set_path(&format!(
            "{CALLBACK_PATH}/{}",
            client::issuer_callback_key(issuer)
        ));
        url
    }
}

pub(crate) fn public_urls() -> Option<PublicUrls> {
    let base = Url::parse(&std::env::var("ROUTER_PUBLIC_URL").ok()?).ok()?;
    if base.scheme() != "https"
        || base.host().is_none()
        || !base.username().is_empty()
        || base.query().is_some()
        || base.fragment().is_some()
    {
        return None;
    }
    Some(PublicUrls {
        authorize: base.join(AUTHORIZE_PATH).ok()?,
        callback: base.join(CALLBACK_PATH).ok()?,
        client: base.join(CLIENT_PATH).ok()?,
    })
}

fn not_configured() -> ApiError {
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Unavailable,
        "MCP account connections are not configured.",
    )
}

fn random_secret() -> Option<Zeroizing<String>> {
    let mut bytes = Zeroizing::new([0_u8; 32]);
    SysRng.try_fill_bytes(&mut bytes[..]).ok()?;
    Some(Zeroizing::new(URL_SAFE_NO_PAD.encode(&bytes[..])))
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

/// Router's client metadata document, whose URL is its `client_id` wherever an
/// authorization server accepts client ID metadata documents.
pub(crate) async fn client_document() -> Response {
    let Some(urls) = public_urls() else {
        return ApiError::not_found("The resource was not found.").into_response();
    };
    (
        [(CACHE_CONTROL, "public, max-age=300")],
        Json(client::client_metadata_document(
            &urls.client,
            CLIENT_NAME,
            &urls.callback,
        )),
    )
        .into_response()
}

pub(crate) async fn authorize(State(pool): State<PgPool>, uri: Uri) -> Response {
    authorization_redirect(&pool, uri.query())
        .await
        .unwrap_or_else(|page| page)
}

async fn authorization_redirect(pool: &PgPool, query: Option<&str>) -> Result<Response, Response> {
    let ticket =
        query_param(query, "ticket").ok_or_else(|| page(StatusCode::BAD_REQUEST, EXPIRED))?;
    let urls = public_urls().ok_or_else(|| page(StatusCode::SERVICE_UNAVAILABLE, UNAVAILABLE))?;
    let state =
        random_secret().ok_or_else(|| page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE))?;
    let redeemed = oauth::redeem_ticket(pool, &ticket, &state)
        .await
        .map_err(|error| {
            tracing::error!(%error, "redeeming an MCP connect ticket failed");
            page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE)
        })?
        .ok_or_else(|| page(StatusCode::BAD_REQUEST, EXPIRED))?;
    let server_id = redeemed.server_id;
    let scope = (!redeemed.scopes.is_empty()).then(|| redeemed.scopes.join(" "));
    let pkce = Pkce::from_verifier(redeemed.pkce_verifier);
    let location = async {
        let issuer = Issuer::parse(&redeemed.issuer)?;
        let server = client::discover_authorization_server(&OAuthHttp::default(), &issuer).await?;
        if redeemed.issuer_in_callback && !server.authorization_response_iss_parameter_supported() {
            return Err(OAuthError::MissingIssuerSupport);
        }
        let identity = client::stored_identity(
            &redeemed.client_kind,
            &redeemed.client_id,
            None,
            TokenEndpointAuthMethod::None,
            &server,
        )?;
        let resource = ResourceUri::parse(&redeemed.resource)?;
        let callback = urls.callback_for(&issuer, redeemed.issuer_in_callback);
        client::authorization_url(
            &server,
            &identity,
            &callback,
            &state,
            &pkce,
            &resource,
            scope.as_deref(),
        )
    }
    .await
    .map_err(|error| {
        tracing::warn!(server_id = %server_id, %error, "an MCP authorization could not start");
        page(StatusCode::BAD_GATEWAY, PROVIDER)
    })?;
    let lifetime = oauth::ATTEMPT_LIFETIME.num_seconds();
    Ok(redirect(
        location.as_str(),
        &format!(
            "{STATE_COOKIE}={}; Path=/; Max-Age={lifetime}; Secure; HttpOnly; SameSite=Lax",
            state.as_str()
        ),
    ))
}

pub(crate) async fn callback(State(pool): State<PgPool>, uri: Uri, headers: HeaderMap) -> Response {
    handle_callback(pool, uri, headers, None).await
}

pub(crate) async fn callback_for_issuer(
    State(pool): State<PgPool>,
    Path(issuer_key): Path<String>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    handle_callback(pool, uri, headers, Some(issuer_key)).await
}

async fn handle_callback(
    pool: PgPool,
    uri: Uri,
    headers: HeaderMap,
    path_key: Option<String>,
) -> Response {
    let query = uri.query().unwrap_or_default();
    let Some(state) = query_param(Some(query), "state") else {
        return page(StatusCode::BAD_REQUEST, EXPIRED);
    };
    // The browser that started the attempt carries its state in a cookie, so a callback
    // replayed into another browser is refused before it can use the state.
    if !state_cookie(&headers)
        .is_some_and(|cookie| bool::from(cookie.as_bytes().ct_eq(state.as_bytes())))
    {
        return page(StatusCode::BAD_REQUEST, EXPIRED);
    }
    let attempt = match oauth::take_callback(&pool, &state).await {
        Ok(Some(attempt)) => attempt,
        Ok(None) => return page(StatusCode::BAD_REQUEST, EXPIRED),
        Err(error) => {
            tracing::error!(%error, "taking an MCP OAuth callback failed");
            return page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE);
        }
    };
    let verified = Issuer::parse(&attempt.issuer).and_then(|issuer| {
        match (attempt.issuer_in_callback, path_key.as_deref()) {
            (true, None) => client::verify_callback(query, &issuer, &state),
            (false, Some(key)) => client::verify_callback_with(
                query,
                &issuer,
                &state,
                CallbackVerification::IssuerPath(key),
            ),
            (true, Some(_)) | (false, None) => Err(OAuthError::CallbackIssuerMismatch),
        }
    });
    let code = match verified {
        Ok(code) => code,
        Err(OAuthError::Provider(ProviderErrorCode::AccessDenied)) => {
            return back_to_application(&attempt, "denied", None);
        }
        Err(error) => {
            tracing::warn!(connection_id = %attempt.connection_id, %error, "an MCP authorization did not complete");
            return back_to_application(&attempt, "failed", None);
        }
    };
    let Some(confirmation) = random_secret() else {
        return page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE);
    };
    match oauth::hold_code(&pool, &attempt, &code, &confirmation).await {
        Ok(true) => back_to_application(&attempt, "authorized", Some(&confirmation)),
        Ok(false) => back_to_application(&attempt, "failed", None),
        Err(error) => {
            tracing::error!(connection_id = %attempt.connection_id, %error, "holding an MCP authorization failed");
            page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE)
        }
    }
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

fn back_to_application(
    attempt: &CallbackAttempt,
    status: &str,
    confirmation: Option<&str>,
) -> Response {
    let Ok(mut url) = Url::parse(&attempt.return_uri) else {
        return page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE);
    };
    {
        let mut query = url.query_pairs_mut();
        query
            .append_pair("connection", &attempt.connection_id.to_string())
            .append_pair("status", status);
        if let Some(confirmation) = confirmation {
            query.append_pair("confirmation", confirmation);
        }
        if let Some(client_state) = &attempt.client_state {
            query.append_pair("state", client_state);
        }
    }
    redirect(
        url.as_str(),
        &format!("{STATE_COOKIE}=; Path=/; Max-Age=0; Secure; HttpOnly; SameSite=Lax"),
    )
}

fn query_param(query: Option<&str>, name: &str) -> Option<Zeroizing<String>> {
    let mut values = form_urlencoded::parse(query?.as_bytes()).filter(|(key, _)| key == name);
    let value = values.next()?.1;
    (values.next().is_none() && !value.is_empty()).then(|| Zeroizing::new(value.into_owned()))
}

fn state_cookie(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .find_map(|pair| pair.trim().strip_prefix(STATE_COOKIE)?.strip_prefix('='))
}

fn redirect(location: &str, cookie: &str) -> Response {
    let (Ok(location), Ok(cookie)) = (
        HeaderValue::from_str(location),
        HeaderValue::from_str(cookie),
    ) else {
        return page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE);
    };
    let mut response = StatusCode::SEE_OTHER.into_response();
    let headers = response.headers_mut();
    headers.insert(LOCATION, location);
    headers.insert(SET_COOKIE, cookie);
    browser_headers(headers);
    response
}

fn page(status: StatusCode, message: &'static str) -> Response {
    let body = format!(
        "<!doctype html><html lang=en><meta charset=utf-8><title>Patina</title><p>{message}</p></html>"
    );
    let mut response = (status, [(CONTENT_TYPE, "text/html; charset=utf-8")], body).into_response();
    browser_headers(response.headers_mut());
    response
}

fn browser_headers(headers: &mut HeaderMap) {
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(
        CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("default-src 'none'; frame-ancestors 'none'"),
    );
    headers.insert("x-robots-tag", HeaderValue::from_static("noindex"));
}
