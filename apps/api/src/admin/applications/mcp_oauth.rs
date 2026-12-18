use axum::{
    Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
};
use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, v1::ErrorCode};
use patina_store::gateway::{
    external,
    oauth::{self, OAuthClient, OAuthRemoval, OAuthTarget, OAuthWrite, ReturnUri, ServerOAuth},
};
use patina_tools::mcp::oauth::{
    self as client, AuthorizationServer, Issuer, OAuthHttp, Registration, ResourceUri,
    TokenEndpointAuthMethod,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    error::ApiError,
    extract::ResourceId,
    mcp_connections::{CLIENT_NAME, public_urls},
};

const NOT_FOUND: &str = "The application or MCP server was not found.";
const OAUTH_NOT_FOUND: &str = "The MCP server has no OAuth configuration.";

/// Router discovers the server's authorization server itself. Without `clientId`, Router keeps
/// the client it registered there before, else uses its client metadata document if the issuer
/// accepts one, else registers itself where the issuer allows dynamic client registration.
#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ConfigureServerOAuth {
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 512))]
    client_id: Option<String>,
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 4096))]
    client_secret: Option<String>,
    /// Scopes requested at consent; defaults to those the server advertises.
    #[cfg_attr(feature = "openapi", schema(max_items = 32))]
    scopes: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct NewReturnUri {
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 2048))]
    uri: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub(crate) struct ReturnUris {
    #[serde(rename = "returnUris")]
    return_uris: Vec<ReturnUri>,
}

pub(super) async fn get(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
) -> Result<Json<ServerOAuth>, ApiError> {
    let (app, server) = ids(segments)?;
    oauth::server_oauth(&pool, app, server)
        .await?
        .map(with_redirect_uri)
        .map(Json)
        .ok_or_else(|| ApiError::not_found(OAUTH_NOT_FOUND))
}

fn with_redirect_uri(mut oauth: ServerOAuth) -> ServerOAuth {
    oauth.redirect_uri = public_urls().and_then(|urls| {
        Issuer::parse(&oauth.issuer)
            .ok()
            .map(|issuer| urls.callback_for(&issuer, oauth.issuer_in_callback).into())
    });
    oauth
}

pub(super) async fn configure(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
    body: Result<Json<ConfigureServerOAuth>, JsonRejection>,
) -> Result<Json<ServerOAuth>, ApiError> {
    let (app, server) = ids(segments)?;
    let Json(body) = body?;
    let client_id = body.client_id.as_deref();
    if client_id.is_some_and(|id| !valid_text(id, 512)) {
        return Err(ApiError::validation("clientId"));
    }
    if body
        .client_secret
        .as_deref()
        .is_some_and(|secret| client_id.is_none() || !valid_text(secret, 4096))
    {
        return Err(ApiError::validation("clientSecret"));
    }
    if body.scopes.as_ref().is_some_and(|scopes| {
        scopes.len() > 32
            || scopes
                .iter()
                .any(|scope| !valid_text(scope, 256) || scope.contains(' '))
    }) {
        return Err(ApiError::validation("scopes"));
    }
    let registered = external::get_server(&pool, app, server)
        .await?
        .ok_or_else(|| ApiError::not_found(NOT_FOUND))?;
    let prepared = prepare(&pool, app, server, &registered.url, body).await?;
    let (target, identity) = prepared.credentials()?;
    written(&oauth::configure_server(&pool, app, server, &target, &identity).await?)?;
    tracing::info!(application_id = %app.0, server_id = %server, "configured MCP server OAuth");
    oauth::server_oauth(&pool, app, server)
        .await?
        .map(with_redirect_uri)
        .map(Json)
        .ok_or_else(|| ApiError::not_found(NOT_FOUND))
}

pub(crate) struct Prepared {
    body: ConfigureServerOAuth,
    chosen: Chosen,
    issuer: String,
    resource: String,
    scopes: Vec<String>,
    issuer_in_callback: bool,
    secret_auth: TokenEndpointAuthMethod,
}

impl Prepared {
    pub(crate) fn credentials(&self) -> Result<(OAuthTarget<'_>, OAuthClient<'_>), ApiError> {
        let body = &self.body;
        let client_id = body.client_id.as_deref();
        let identity = match (&self.chosen, client_id) {
            (Chosen::Given, Some(client_id)) => {
                let token_endpoint_auth_method = if body.client_secret.is_some() {
                    self.secret_auth
                } else {
                    TokenEndpointAuthMethod::None
                };
                OAuthClient::Preregistered {
                    client_id,
                    client_secret: body.client_secret.as_deref(),
                    token_endpoint_auth_method,
                }
            }
            (Chosen::Kept(client_id), _) => OAuthClient::KeepDynamic { client_id },
            (Chosen::MetadataDocument(client_id), _) => OAuthClient::MetadataDocument { client_id },
            (Chosen::Registered(client, secret_expires_at), _) => OAuthClient::Dynamic {
                client_id: client.client_id.as_str(),
                client_secret: client.client_secret.as_deref().map(String::as_str),
                token_endpoint_auth_method: client.token_endpoint_auth_method,
                secret_expires_at: *secret_expires_at,
            },
            (Chosen::Given, None) => return Err(ApiError::validation("clientId")),
        };

        Ok((
            OAuthTarget {
                issuer: &self.issuer,
                resource: &self.resource,
                scopes: &self.scopes,
                issuer_in_callback: self.issuer_in_callback,
            },
            identity,
        ))
    }
}

pub(crate) async fn automatic(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
    url: &str,
) -> Result<Prepared, ApiError> {
    prepare(
        pool,
        app,
        server,
        url,
        ConfigureServerOAuth {
            client_id: None,
            client_secret: None,
            scopes: None,
        },
    )
    .await
}

async fn prepare(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
    url: &str,
    mut body: ConfigureServerOAuth,
) -> Result<Prepared, ApiError> {
    let client_id = body.client_id.as_deref();
    let http = OAuthHttp::default();
    let discovered = async {
        let resource = ResourceUri::parse(url)?;
        let challenge = client::probe_challenge(&http, &resource).await?;
        let protected = client::discover_resource(&http, &resource, challenge.as_ref()).await?;
        let issuer = protected
            .authorization_servers
            .first()
            .ok_or(client::OAuthError::Discovery)?;
        let authorization = client::discover_authorization_server(&http, issuer).await?;
        Ok::<_, client::OAuthError>((challenge, protected, authorization))
    }
    .await
    .map_err(|error| {
        tracing::warn!(application_id = %app.0, server_id = %server, %error, "MCP OAuth discovery failed");
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            ErrorCode::Unavailable,
            "The MCP server's OAuth metadata could not be used.",
        )
    })?;
    let (challenge, protected, authorization) = discovered;
    let issuer_in_callback = authorization.authorization_response_iss_parameter_supported();
    let chosen = if client_id.is_some() {
        Chosen::Given
    } else {
        choose_client(pool, app, server, &http, &authorization).await?
    };
    let scopes = body
        .scopes
        .take()
        .unwrap_or_else(|| default_scopes(&protected, challenge.as_ref()));

    Ok(Prepared {
        body,
        chosen,
        issuer: authorization.issuer().as_str().into(),
        resource: protected.resource.as_str().into(),
        scopes,
        issuer_in_callback,
        secret_auth: authorization.preferred_secret_auth_method(),
    })
}

fn default_scopes(
    protected: &client::ProtectedResource,
    challenge: Option<&client::Challenge>,
) -> Vec<String> {
    if protected.scopes_supported.is_empty() {
        challenge
            .and_then(|challenge| challenge.scope.as_deref())
            .map(|scope| scope.split_ascii_whitespace().map(str::to_owned).collect())
            .unwrap_or_default()
    } else {
        protected.scopes_supported.clone()
    }
}

fn written(write: &OAuthWrite) -> Result<(), ApiError> {
    match write {
        OAuthWrite::Saved => Ok(()),
        OAuthWrite::NotFound => Err(ApiError::not_found(NOT_FOUND)),
        OAuthWrite::ServerChanged => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The MCP server's URL changed while it was being configured. Try again.",
        )),
        OAuthWrite::ClientChanged => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The MCP server's OAuth client changed while it was being configured. Try again.",
        )),
        OAuthWrite::NoKey => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Unavailable,
            "MCP account connections are not configured.",
        )),
    }
}

enum Chosen {
    Given,
    Kept(String),
    MetadataDocument(String),
    Registered(Registration, Option<DateTime<Utc>>),
}

/// Without an operator's `clientId`: the client Router registered here before, then Router's
/// metadata document, then a fresh registration (the MCP authorization spec's order).
async fn choose_client(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
    http: &OAuthHttp,
    authorization: &AuthorizationServer,
) -> Result<Chosen, ApiError> {
    let issuer = authorization.issuer().as_str();
    let issuer_in_callback = authorization.authorization_response_iss_parameter_supported();
    if let Some(client_id) =
        oauth::reusable_registration(pool, app, server, issuer, issuer_in_callback).await?
    {
        return Ok(Chosen::Kept(client_id));
    }
    let urls = public_urls();
    // CIMD lists a single redirect URI and cannot enumerate per-issuer paths; require RFC 9207.
    if let Some(urls) = urls.as_ref()
        && authorization.client_id_metadata_document_supported()
        && issuer_in_callback
    {
        return Ok(Chosen::MetadataDocument(urls.client.to_string()));
    }
    let (Some(urls), true) = (urls, authorization.registration_endpoint().is_some()) else {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The authorization server needs a registered clientId.",
        ));
    };
    let callback = urls.callback_for(authorization.issuer(), issuer_in_callback);
    match client::register_client(http, authorization, CLIENT_NAME, &callback).await {
        Ok(client) => {
            let Ok(expires_at) = client
                .secret_expires_at
                .map(|seconds| {
                    i64::try_from(seconds)
                        .ok()
                        .and_then(|seconds| DateTime::from_timestamp(seconds, 0))
                        .ok_or(())
                })
                .transpose()
            else {
                return Err(registration_refused(
                    app,
                    server,
                    &client::OAuthError::InvalidRegistration,
                ));
            };
            tracing::info!(application_id = %app.0, server_id = %server, "registered an MCP OAuth client");
            Ok(Chosen::Registered(client, expires_at))
        }
        Err(error) => Err(registration_refused(app, server, &error)),
    }
}

fn registration_refused(app: ApplicationId, server: Uuid, error: &client::OAuthError) -> ApiError {
    tracing::warn!(application_id = %app.0, server_id = %server, %error, "MCP OAuth client registration failed");
    ApiError::new(
        StatusCode::BAD_GATEWAY,
        ErrorCode::Unavailable,
        "The authorization server refused to register Router. Register a client there and give its clientId.",
    )
}

pub(super) async fn remove(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    let (app, server) = ids(segments)?;
    match oauth::remove_server_oauth(&pool, app, server).await? {
        OAuthRemoval::Removed => {
            tracing::info!(application_id = %app.0, server_id = %server, "removed MCP server OAuth");
            Ok(StatusCode::NO_CONTENT)
        }
        OAuthRemoval::NotFound => Err(ApiError::not_found(OAUTH_NOT_FOUND)),
        OAuthRemoval::OnlyMode => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "OAuth is the server's only auth mode; allow another before removing it.",
        )),
    }
}

pub(super) async fn list_return_uris(
    State(pool): State<PgPool>,
    ResourceId(app): ResourceId,
) -> Result<Json<ReturnUris>, ApiError> {
    Ok(Json(ReturnUris {
        return_uris: oauth::list_return_uris(&pool, ApplicationId(app)).await?,
    }))
}

pub(super) async fn add_return_uri(
    State(pool): State<PgPool>,
    ResourceId(app): ResourceId,
    body: Result<Json<NewReturnUri>, JsonRejection>,
) -> Result<(StatusCode, Json<ReturnUri>), ApiError> {
    let Json(body) = body?;
    if !oauth::valid_return_uri(&body.uri) {
        return Err(ApiError::validation("uri"));
    }
    let saved = oauth::add_return_uri(&pool, ApplicationId(app), &body.uri)
        .await?
        .ok_or_else(|| ApiError::not_found("The application was not found."))?;
    tracing::info!(application_id = %app, return_uri_id = %saved.id, "allowed an MCP OAuth return address");
    Ok((StatusCode::CREATED, Json(saved)))
}

pub(super) async fn delete_return_uri(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    let (app, id) = ids(segments)?;
    if oauth::delete_return_uri(&pool, app, id).await? {
        tracing::info!(application_id = %app.0, return_uri_id = %id, "removed an MCP OAuth return address");
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found(
            "The application or return address was not found.",
        ))
    }
}

fn valid_text(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value.bytes().all(|byte| (b' '..=b'~').contains(&byte))
}

fn ids(
    segments: Result<Path<(String, String)>, PathRejection>,
) -> Result<(ApplicationId, uuid::Uuid), ApiError> {
    let Path((app, id)) = segments?;
    let ResourceId(app) = ResourceId::parse(&app)?;
    let ResourceId(id) = ResourceId::parse(&id)?;
    Ok((ApplicationId(app), id))
}
