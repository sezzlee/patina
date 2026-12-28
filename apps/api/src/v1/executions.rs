use axum::{
    Json,
    extract::{Request, State},
    http::StatusCode,
};
use sqlx::PgPool;

use crate::{
    NoStore,
    error::ApiError,
    extract::{ResourceId, Scope, decode, idempotency_key},
    no_store,
};

use super::runs::execution_receipt;

pub(crate) async fn resume_execution(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(root): ResourceId,
    mut request: Request,
) -> Result<
    (
        StatusCode,
        NoStore<Json<patina_contracts::v1::ResumeExecutionReceipt>>,
    ),
    ApiError,
> {
    let body = decode(&mut request)?;
    let result = patina_store::limit_waits::resume_execution(
        &pool,
        scope.as_store_scope(),
        root,
        idempotency_key(request.headers())?,
        body,
        patina_store::limit_waits::Authority::Application,
    )
    .await?;
    execution_receipt(root, &result)
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ExecutionQuery {
    experiment_variant_id: String,
    after: Option<uuid::Uuid>,
}

pub(crate) async fn roots(
    State(pool): State<PgPool>,
    scope: Scope,
    query: Result<axum::extract::Query<ExecutionQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<NoStore<Json<patina_contracts::v1::ExecutionRoots>>, ApiError> {
    let axum::extract::Query(filter) = query?;
    if !patina_contracts::v1::valid_run_feature(&filter.experiment_variant_id) {
        return Err(ApiError::validation("experimentVariantId"));
    }
    Ok(no_store(Json(
        patina_store::evidence::roots(
            &pool,
            scope.as_store_scope(),
            &filter.experiment_variant_id,
            filter.after,
        )
        .await?,
    )))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ResourcesQuery {
    node_id: Option<uuid::Uuid>,
}
pub(crate) async fn execution_resources(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(root): ResourceId,
    query: Result<axum::extract::Query<ResourcesQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<NoStore<Json<patina_contracts::v1::ExecutionResources>>, ApiError> {
    let axum::extract::Query(filter) = query?;
    let result = patina_store::ledger::resource_snapshot(
        &pool,
        patina_store::ledger::Reader::Actor(scope.as_store_scope()),
        root,
        filter.node_id,
    )
    .await?
    .ok_or_else(|| ApiError::not_found("The execution was not found."))?;
    Ok(no_store(Json(result)))
}

pub(crate) async fn tree(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(root): ResourceId,
) -> Result<NoStore<Json<patina_contracts::v1::ExecutionTree>>, ApiError> {
    let access = patina_store::evidence::Access::Actor(scope.as_store_scope());
    let trace = patina_store::evidence::tree(&pool, access, root)
        .await?
        .ok_or_else(|| ApiError::not_found("The execution was not found."))?;
    Ok(no_store(Json(trace)))
}
