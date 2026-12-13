use axum::{
    Json,
    extract::{Query, State, rejection::QueryRejection},
    response::IntoResponse,
};
use patina_contracts::admin::AdminLiveQuery;
use patina_store::admin::live;
use sqlx::PgPool;

use crate::{error::ApiError, no_store};

admin_routes! {
    () {
        get "/live" => snapshot;
    }
}

async fn snapshot(
    State(pool): State<PgPool>,
    filters: Result<Query<AdminLiveQuery>, QueryRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Query(filters) = filters.map_err(|_| ApiError::validation("request"))?;
    Ok(no_store(Json(live::snapshot(&pool, filters).await?)))
}
