use crate::{
    NoStore,
    error::ApiError,
    extract::{ResourceId, Scope, decode},
    no_store,
    session_files::{Attachment, SessionObjects},
};
use axum::{
    Extension, Json,
    extract::{Path, Request, State, rejection::PathRejection},
    http::{
        StatusCode,
        header::{CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS},
    },
};
use patina_contracts::{
    SessionId,
    v1::{CreateTeam, PublishTeamShare, Team, TeamShare},
};
use patina_store::teams;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

fn missing() -> ApiError {
    ApiError::not_found("Team resource unavailable.")
}

pub(crate) async fn create(
    State(pool): State<PgPool>,
    scope: Scope,
    mut request: Request,
) -> Result<NoStore<Json<Team>>, ApiError> {
    let input: CreateTeam = decode(&mut request)?;
    Ok(no_store(Json(
        teams::create(&pool, scope.as_store_scope(), &input).await?,
    )))
}
pub(crate) async fn get(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
) -> Result<NoStore<Json<Team>>, ApiError> {
    Ok(no_store(Json(
        teams::get(&pool, scope.as_store_scope(), id)
            .await?
            .ok_or_else(missing)?,
    )))
}
pub(crate) async fn share(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
    mut request: Request,
) -> Result<NoStore<Json<Uuid>>, ApiError> {
    let body: PublishTeamShare = decode(&mut request)?;
    Ok(no_store(Json(
        teams::publish(&pool, scope.as_store_scope(), id, &body)
            .await?
            .ok_or_else(missing)?,
    )))
}
pub(crate) async fn get_share(
    State(pool): State<PgPool>,
    scope: Scope,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<NoStore<Json<TeamShare>>, ApiError> {
    let Path((team, id)) = path?;
    Ok(no_store(Json(
        teams::share(&pool, scope.as_store_scope(), team, id)
            .await?
            .ok_or_else(missing)?,
    )))
}

pub(crate) async fn revoke(
    State(pool): State<PgPool>,
    scope: Scope,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    let Path((team, session)) = path?;
    if !teams::revoke(&pool, scope.as_store_scope(), team, SessionId(session)).await? {
        return Err(missing());
    }
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) async fn file(
    State(pool): State<PgPool>,
    scope: Scope,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
    Extension(objects): Extension<SessionObjects>,
) -> Result<Attachment, ApiError> {
    let Path((team, id)) = path?;
    let file = teams::file(&pool, scope.as_store_scope(), team, id)
        .await?
        .ok_or_else(missing)?;
    let bytes = objects
        .require("File storage unavailable.")?
        .get(&file.key)
        .await
        .map_err(|_| ApiError::internal())?
        .ok_or_else(missing)?;
    if Sha256::digest(&bytes)[..] != file.digest || !file.current(&pool).await? {
        return Err(missing());
    }
    Ok((
        [
            (CONTENT_TYPE, "application/octet-stream"),
            (CONTENT_DISPOSITION, "attachment"),
            (X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (CACHE_CONTROL, "no-store"),
        ],
        bytes,
    ))
}

#[cfg(feature = "openapi")]
pub(crate) fn operations() -> Vec<crate::openapi::operations::Route> {
    use crate::openapi::operations::{
        BINARY, JSON, binary, errors, json, json_body, parameter, response, scoped, session_id,
        string,
    };
    use utoipa::openapi::{
        Content,
        path::{HttpMethod, ParameterIn, PathItem},
        schema::{KnownFormat, SchemaFormat},
    };
    let uuid = || string().format(Some(SchemaFormat::KnownFormat(KnownFormat::Uuid)));
    let resource = |name: &str| {
        errors(
            scoped(name).parameter(parameter("id", ParameterIn::Path, true, uuid())),
            &[("404", "Team resource unavailable.")],
        )
    };
    vec![
        (
            "/v1/teams",
            PathItem::new(
                HttpMethod::Post,
                errors(
                    scoped("createTeam")
                        .request_body(Some(json_body::<CreateTeam>()))
                        .response("200", json::<Team>("Pinned team.")),
                    &[
                        ("404", "Agent unavailable."),
                        ("413", "Body too large."),
                        ("422", "Invalid team or agent."),
                        ("503", "Workers updating."),
                    ],
                ),
            ),
        ),
        (
            "/v1/teams/{id}",
            PathItem::new(
                HttpMethod::Get,
                resource("getTeam")
                    .response("200", json::<Team>("Members and recent tasks and shares.")),
            ),
        ),
        (
            "/v1/teams/{id}/shares",
            PathItem::new(
                HttpMethod::Post,
                errors(resource("publishTeamShare"), &[("413", "Body too large.")])
                    .request_body(Some(json_body::<PublishTeamShare>()))
                    .response(
                        "200",
                        response("Share ID.").content(JSON, Content::new(Some(uuid()))),
                    ),
            ),
        ),
        (
            "/v1/teams/{id}/shares/{share_id}",
            PathItem::new(
                HttpMethod::Get,
                resource("getTeamShare")
                    .parameter(parameter("share_id", ParameterIn::Path, true, uuid()))
                    .response(
                        "200",
                        json::<TeamShare>("Full finding or current file metadata."),
                    ),
            ),
        ),
        (
            "/v1/teams/{id}/members/{session_id}",
            PathItem::new(
                HttpMethod::Delete,
                resource("revokeTeamMember")
                    .parameter(session_id())
                    .response("204", response("Member access revoked.")),
            ),
        ),
        (
            "/v1/teams/{id}/files/{share_id}",
            PathItem::new(
                HttpMethod::Get,
                errors(
                    resource("downloadTeamFile"),
                    &[("422", "File storage unavailable.")],
                )
                .parameter(parameter("share_id", ParameterIn::Path, true, uuid()))
                .response(
                    "200",
                    response("Shared file attachment.").content(BINARY, binary()),
                ),
            ),
        ),
    ]
}
