use axum::{
    Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
};
use patina_contracts::ApplicationId;
use patina_store::gateway::catalog::{
    self, PatchServer, PatchTool, ServerPolicy, ToolPolicies, ToolPolicy,
};
use sqlx::PgPool;

use crate::{error::ApiError, extract::ResourceId};

fn missing() -> ApiError {
    ApiError::not_found("The gateway or tool was not found.")
}

pub(super) async fn get(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
) -> Result<Json<ServerPolicy>, ApiError> {
    Ok(Json(
        catalog::server(&pool, ApplicationId(id), PatchServer::default(), false)
            .await?
            .ok_or_else(missing)?,
    ))
}

pub(super) async fn patch(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
    body: Result<Json<PatchServer>, JsonRejection>,
) -> Result<Json<ServerPolicy>, ApiError> {
    let Json(patch) = body?;
    if patch
        .tool_ceiling
        .as_ref()
        .is_some_and(|ceiling| !ceiling.is_valid())
    {
        return Err(ApiError::validation("toolCeiling.tools"));
    }
    Ok(Json(
        catalog::server(&pool, ApplicationId(id), patch, false)
            .await?
            .ok_or_else(missing)?,
    ))
}

pub(super) async fn discover(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
) -> Result<(StatusCode, Json<ServerPolicy>), ApiError> {
    let policy = catalog::server(&pool, ApplicationId(id), PatchServer::default(), true)
        .await?
        .ok_or_else(missing)?;
    Ok((StatusCode::ACCEPTED, Json(policy)))
}

pub(super) async fn list(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
) -> Result<Json<ToolPolicies>, ApiError> {
    let tools = catalog::list_tools(&pool, ApplicationId(id))
        .await?
        .ok_or_else(missing)?;
    Ok(Json(ToolPolicies { tools }))
}

pub(super) async fn patch_tool(
    State(pool): State<PgPool>,
    segments: Result<Path<(String, String)>, PathRejection>,
    request: Result<Json<PatchTool>, JsonRejection>,
) -> Result<Json<ToolPolicy>, ApiError> {
    let Path((id, tool)) = segments?;
    let ResourceId(id) = ResourceId::parse(&id)?;
    let ResourceId(tool) = ResourceId::parse(&tool)?;
    let Json(changes) = request?;
    Ok(Json(
        catalog::patch_tool(&pool, ApplicationId(id), tool, changes)
            .await?
            .ok_or_else(missing)?,
    ))
}
