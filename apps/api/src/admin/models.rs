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
    model_id: Option<String>,
}

async fn list(
    State(pool): State<PgPool>,
    query: Result<Query<ModelsQuery>, QueryRejection>,
) -> Result<Json<ListAdminModelsResponse>, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::validation("credentialRef"))?;
    if query.model_id.as_ref().is_some_and(|id| {
        id.trim().is_empty() || id.contains('\0') || id.encode_utf16().count() > 200
    }) {
        return Err(ApiError::validation("modelId"));
    }
    let models = models::list(&pool, &query.credential_ref, query.model_id.as_deref())
        .await?
        .ok_or_else(|| ApiError::not_found("The credential was not found."))?;
    Ok(Json(models))
}
