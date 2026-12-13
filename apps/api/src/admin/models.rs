use axum::{
    Json,
    extract::{Query, State, rejection::QueryRejection},
};
use patina_contracts::admin::ListAdminModelsResponse;
use patina_store::admin::models;
use serde::Deserialize;
use sqlx::PgPool;

use crate::error::ApiError;

admin_routes! {
    () {
        get "/models" => list;
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelsQuery {
    credential_ref: String,
}

async fn list(
    State(pool): State<PgPool>,
    query: Result<Query<ModelsQuery>, QueryRejection>,
) -> Result<Json<ListAdminModelsResponse>, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::validation("credentialRef"))?;
    let models = models::list(&pool, &query.credential_ref)
        .await?
        .ok_or_else(|| ApiError::not_found("The credential was not found."))?;
    Ok(Json(ListAdminModelsResponse { models }))
}
