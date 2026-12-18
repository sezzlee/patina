use axum::{
    Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
};
use patina_contracts::{ApplicationId, v1::ErrorCode};
use patina_store::gateway::external::{
    self, ExternalServer, ExternalServers, NewExternalServer, PatchExternalServer,
    SecretHeadersRemoval, SecretHeadersStatus, SecretHeadersWrite, ServerWrite,
};
use patina_tools::mcp::{ProbeAuth, ProbeError, SecretHeader, probe_server};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use zeroize::Zeroizing;

use crate::{error::ApiError, extract::ResourceId};

const NOT_FOUND: &str = "The application or MCP server was not found.";

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SecretHeaderInput {
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 128))]
    name: String,
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = String, write_only, min_length = 1, max_length = 8192)
    )]
    value: Zeroizing<String>,
}

impl From<SecretHeaderInput> for SecretHeader {
    fn from(input: SecretHeaderInput) -> Self {
        Self {
            name: input.name,
            value: input.value,
        }
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PutSecretHeadersRequest {
    #[cfg_attr(feature = "openapi", schema(min_items = 1, max_items = 16))]
    headers: Vec<SecretHeaderInput>,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ProbeMcpServerRequest {
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 2048))]
    url: String,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(max_items = 16))]
    headers: Vec<SecretHeaderInput>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub(crate) enum ProbeMcpServerAuth {
    None,
    Oauth,
    HeadersRequired,
    Unknown,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub(crate) struct ProbeMcpServerOAuth {
    resource: String,
    issuer: String,
    cimd: bool,
    dcr: bool,
    rfc9207: bool,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub(crate) struct ProbeMcpServerTool {
    name: String,
    description: String,
    read_only: bool,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub(crate) struct ProbeMcpServerResponse {
    reachable: bool,
    http_status: Option<u16>,
    protocol_version: Option<String>,
    auth: ProbeMcpServerAuth,
    oauth: Option<ProbeMcpServerOAuth>,
    tools: Vec<ProbeMcpServerTool>,
}

pub(super) async fn list(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
) -> Result<Json<ExternalServers>, ApiError> {
    let servers = external::list_servers(&pool, ApplicationId(id))
        .await?
        .ok_or_else(|| ApiError::not_found(NOT_FOUND))?;
    Ok(Json(ExternalServers { servers }))
}

pub(super) async fn create(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
    body: Result<Json<NewExternalServer>, JsonRejection>,
) -> Result<(StatusCode, Json<ExternalServer>), ApiError> {
    let Json(server) = body?;
    let saved = saved(external::create_server(&pool, ApplicationId(id), server).await?)?;
    tracing::info!(application_id = %id, server_id = %saved.id, "registered external MCP server");
    Ok((StatusCode::CREATED, Json(saved)))
}

pub(super) async fn get(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
) -> Result<Json<ExternalServer>, ApiError> {
    let (app, server) = ids(segments)?;
    external::get_server(&pool, app, server)
        .await?
        .map(Json)
        .ok_or_else(|| ApiError::not_found(NOT_FOUND))
}

pub(super) async fn patch(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
    body: Result<Json<PatchExternalServer>, JsonRejection>,
) -> Result<Json<ExternalServer>, ApiError> {
    let (app, server) = ids(segments)?;
    let Json(changes) = body?;
    let saved = saved(external::patch_server(&pool, app, server, changes).await?)?;
    tracing::info!(application_id = %app.0, server_id = %server, "updated external MCP server");
    Ok(Json(saved))
}

pub(super) async fn delete(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    let (app, server) = ids(segments)?;
    match external::delete_server(&pool, app, server).await? {
        external::ServerDeletion::Deleted => {
            tracing::info!(application_id = %app.0, server_id = %server, "removed external MCP server");
            Ok(StatusCode::NO_CONTENT)
        }
        external::ServerDeletion::OwnedByPlugin => Err(ApiError::owned_by_plugin()),
        external::ServerDeletion::NotFound => Err(ApiError::not_found(NOT_FOUND)),
    }
}

pub(super) async fn put_secret_headers(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
    body: Result<Json<PutSecretHeadersRequest>, JsonRejection>,
) -> Result<Json<SecretHeadersStatus>, ApiError> {
    let (app, server) = ids(segments)?;
    let Json(body) = body?;
    let headers: Vec<SecretHeader> = body.headers.into_iter().map(SecretHeader::from).collect();
    match external::put_secret_headers(&pool, app, server, &headers).await? {
        SecretHeadersWrite::Saved(status) => {
            tracing::info!(
                application_id = %app.0,
                server_id = %server,
                header_count = status.header_names.len(),
                "updated external MCP server secret headers"
            );
            Ok(Json(status))
        }
        SecretHeadersWrite::NotFound => Err(ApiError::not_found(NOT_FOUND)),
        SecretHeadersWrite::NoKey => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Unavailable,
            "MCP secret header storage is not configured.",
        )),
        SecretHeadersWrite::Invalid(_) => Err(ApiError::validation("headers")),
    }
}

pub(super) async fn delete_secret_headers(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    let (app, server) = ids(segments)?;
    match external::delete_secret_headers(&pool, app, server).await? {
        SecretHeadersRemoval::Removed => {
            tracing::info!(
                application_id = %app.0,
                server_id = %server,
                "removed external MCP server secret headers"
            );
            Ok(StatusCode::NO_CONTENT)
        }
        SecretHeadersRemoval::NotFound => Err(ApiError::not_found(NOT_FOUND)),
        SecretHeadersRemoval::OnlyMode => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "Application secret is the server's only auth mode; allow another before removing its headers.",
        )),
    }
}

pub(super) async fn probe(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
    body: Result<Json<ProbeMcpServerRequest>, JsonRejection>,
) -> Result<Json<ProbeMcpServerResponse>, ApiError> {
    let Json(body) = body?;
    if !external::application_exists(&pool, ApplicationId(id)).await? {
        return Err(ApiError::not_found(NOT_FOUND));
    }
    let headers: Vec<SecretHeader> = body.headers.into_iter().map(SecretHeader::from).collect();
    let report = probe_server(&body.url, &headers)
        .await
        .map_err(|error| match error {
            ProbeError::Address => ApiError::validation("url"),
            ProbeError::InvalidHeaders(_) => ApiError::validation("headers"),
        })?;
    Ok(Json(ProbeMcpServerResponse {
        reachable: report.reachable,
        http_status: report.http_status,
        protocol_version: report.protocol_version,
        auth: match report.auth {
            ProbeAuth::None => ProbeMcpServerAuth::None,
            ProbeAuth::Oauth => ProbeMcpServerAuth::Oauth,
            ProbeAuth::HeadersRequired => ProbeMcpServerAuth::HeadersRequired,
            ProbeAuth::Unknown => ProbeMcpServerAuth::Unknown,
        },
        oauth: report.oauth.map(|oauth| ProbeMcpServerOAuth {
            resource: oauth.resource,
            issuer: oauth.issuer,
            cimd: oauth.cimd,
            dcr: oauth.dcr,
            rfc9207: oauth.rfc9207,
        }),
        tools: report
            .tools
            .into_iter()
            .map(|tool| ProbeMcpServerTool {
                name: tool.name,
                description: tool.description,
                read_only: tool.read_only,
            })
            .collect(),
    }))
}

fn ids(
    segments: Result<Path<(String, String)>, PathRejection>,
) -> Result<(ApplicationId, uuid::Uuid), ApiError> {
    let Path((app, server)) = segments?;
    let ResourceId(app) = ResourceId::parse(&app)?;
    let ResourceId(server) = ResourceId::parse(&server)?;
    Ok((ApplicationId(app), server))
}

fn saved(write: ServerWrite) -> Result<ExternalServer, ApiError> {
    match write {
        ServerWrite::Saved(server) => Ok(server),
        ServerWrite::OwnedByPlugin => Err(ApiError::owned_by_plugin()),
        ServerWrite::NotFound => Err(ApiError::not_found(NOT_FOUND)),
        ServerWrite::NameTaken => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "An MCP server with this name already exists in the application.",
        )),
        ServerWrite::Invalid(field) => Err(ApiError::validation(field)),
        ServerWrite::AuthModeRequiresOAuth => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "OAuth must be configured before enabling oauth_connection.",
        )),
        ServerWrite::AuthModeRequiresSecretHeaders => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "Secret headers must be configured before enabling application_secret.",
        )),
    }
}
