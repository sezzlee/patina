use axum::{
    Json,
    extract::{Request, State},
    http::StatusCode,
    response::IntoResponse,
};
use patina_contracts::{
    RunId,
    v1::{ErrorCode, RotateGatewayGrant},
};
use patina_store::gateway::{self, RotateOutcome};
use sqlx::PgPool;

use crate::{
    error::ApiError,
    extract::{ResourceId, Scope, decode},
    no_store,
};

pub(crate) async fn get(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
) -> impl IntoResponse {
    no_store(
        async {
            gateway::grant_authority(&pool, scope.as_store_scope(), RunId(id))
                .await?
                .map(Json)
                .ok_or_else(|| ApiError::not_found("No live fenced gateway grant was found."))
        }
        .await,
    )
}

pub(crate) async fn rotate(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
    mut request: Request,
) -> impl IntoResponse {
    no_store(
        async {
            let rotation: RotateGatewayGrant = decode(&mut request)?;
            rotation
                .validate()
                .map_err(|field| ApiError::validation(field.0))?;
            match gateway::rotate_grant(&pool, scope.as_store_scope(), RunId(id), &rotation).await?
            {
                RotateOutcome::Rotated(authority) => Ok(Json(authority)),
                RotateOutcome::NotFound => Err(ApiError::not_found("The run was not found.")),
                RotateOutcome::Conflict => Err(ApiError::new(
                    StatusCode::CONFLICT,
                    ErrorCode::Conflict,
                    "The live gateway grant does not match the requested rotation.",
                )),
            }
        }
        .await,
    )
}
