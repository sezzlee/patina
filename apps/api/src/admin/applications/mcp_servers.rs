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
    self, ExternalServer, ExternalServers, NewExternalServer, PatchExternalServer, ServerWrite,
};
use sqlx::PgPool;

use crate::{error::ApiError, extract::ResourceId};

const NOT_FOUND: &str = "The application or MCP server was not found.";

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
    if external::delete_server(&pool, app, server).await? {
        tracing::info!(application_id = %app.0, server_id = %server, "removed external MCP server");
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found(NOT_FOUND))
    }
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
        ServerWrite::NotFound => Err(ApiError::not_found(NOT_FOUND)),
        ServerWrite::NameTaken => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "An MCP server with this name already exists in the application.",
        )),
        ServerWrite::Invalid(field) => Err(ApiError::validation(field)),
    }
}
